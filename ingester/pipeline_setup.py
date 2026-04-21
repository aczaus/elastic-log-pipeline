"""
Bootstraps all Elasticsearch resources for the log pipeline:
  - ILM policy
  - Component templates (mappings + settings)
  - Index template
  - Ingest pipeline
  - Data stream
"""

import json
import os
import sys
import time
from pathlib import Path

from dotenv import load_dotenv
from elasticsearch import Elasticsearch, NotFoundError

load_dotenv(Path(__file__).parent.parent / ".env")

CONFIG_DIR = Path(__file__).parent.parent / "config"

ES_HOST = os.environ.get("ES_HOST", "http://localhost:9200")
ES_USER = os.environ.get("ES_USER", "elastic")
ES_PASSWORD = os.environ["ES_PASSWORD"]

ILM_POLICY_NAME = "logs-webtraffic-policy"
COMPONENT_MAPPINGS_NAME = "logs-webtraffic-mappings"
COMPONENT_SETTINGS_NAME = "logs-webtraffic-settings"
INDEX_TEMPLATE_NAME = "logs-webtraffic"
INGEST_PIPELINE_NAME = "logs-webtraffic-pipeline"
DATA_STREAM_NAME = "logs-webtraffic-default"


def wait_for_elasticsearch(client: Elasticsearch, retries: int = 20, delay: float = 5.0) -> None:
    for attempt in range(1, retries + 1):
        try:
            info = client.info()
            print(f"Connected to Elasticsearch {info['version']['number']}")
            return
        except Exception as exc:
            print(f"  Attempt {attempt}/{retries}: not ready ({exc}). Retrying in {delay}s...")
            time.sleep(delay)
    print("ERROR: Elasticsearch did not become available in time.")
    sys.exit(1)


def load_json(filename: str) -> dict:
    path = CONFIG_DIR / filename
    with open(path) as f:
        return json.load(f)


def setup_ilm_policy(client: Elasticsearch) -> None:
    policy = load_json("ilm_policy.json")
    client.ilm.put_lifecycle(name=ILM_POLICY_NAME, policy=policy["policy"])
    print(f"  ILM policy '{ILM_POLICY_NAME}' applied.")


def setup_component_templates(client: Elasticsearch) -> None:
    mappings = load_json("component_template_mappings.json")
    client.cluster.put_component_template(name=COMPONENT_MAPPINGS_NAME, **mappings)
    print(f"  Component template '{COMPONENT_MAPPINGS_NAME}' applied.")

    settings = load_json("component_template_settings.json")
    client.cluster.put_component_template(name=COMPONENT_SETTINGS_NAME, **settings)
    print(f"  Component template '{COMPONENT_SETTINGS_NAME}' applied.")


def setup_index_template(client: Elasticsearch) -> None:
    template = load_json("index_template.json")
    client.indices.put_index_template(name=INDEX_TEMPLATE_NAME, **template)
    print(f"  Index template '{INDEX_TEMPLATE_NAME}' applied.")


def setup_ingest_pipeline(client: Elasticsearch) -> None:
    pipeline = load_json("ingest_pipeline.json")
    client.ingest.put_pipeline(id=INGEST_PIPELINE_NAME, **pipeline)
    print(f"  Ingest pipeline '{INGEST_PIPELINE_NAME}' applied.")


def setup_data_stream(client: Elasticsearch) -> None:
    try:
        client.indices.get_data_stream(name=DATA_STREAM_NAME)
        print(f"  Data stream '{DATA_STREAM_NAME}' already exists.")
    except NotFoundError:
        client.indices.create_data_stream(name=DATA_STREAM_NAME)
        print(f"  Data stream '{DATA_STREAM_NAME}' created.")


def setup_kibana_index_pattern() -> None:
    # Kibana data view creation requires the Kibana API; print instructions instead.
    print("\n  Kibana setup:")
    print("    1. Open http://localhost:5601")
    print("    2. Stack Management → Index Patterns (Data Views)")
    print(f"    3. Create data view with pattern: {DATA_STREAM_NAME}")
    print("    4. Set @timestamp as the time field.")


def main() -> None:
    client = Elasticsearch(
        ES_HOST,
        basic_auth=(ES_USER, ES_PASSWORD),
        request_timeout=30,
    )

    print("Waiting for Elasticsearch...")
    wait_for_elasticsearch(client)

    print("\nApplying ILM policy...")
    setup_ilm_policy(client)

    print("Applying component templates...")
    setup_component_templates(client)

    print("Applying index template...")
    setup_index_template(client)

    print("Applying ingest pipeline...")
    setup_ingest_pipeline(client)

    print("Creating data stream...")
    setup_data_stream(client)

    setup_kibana_index_pattern()

    print("\nPipeline setup complete.")


if __name__ == "__main__":
    main()
