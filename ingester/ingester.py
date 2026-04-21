"""
Tails a Combined Log Format access log, parses each line into ECS fields,
and bulk-indexes documents into an Elasticsearch data stream via the
ingest pipeline (which handles GeoIP + user-agent enrichment).

Usage:
    python ingester.py [--log PATH] [--batch-size N] [--flush-interval SECONDS]
"""

import argparse
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Generator

from dotenv import load_dotenv
from elasticsearch import Elasticsearch, helpers

load_dotenv(Path(__file__).parent.parent / ".env")

# ── Configuration ──────────────────────────────────────────────────────────────

ES_HOST = os.environ.get("ES_HOST", "http://localhost:9200")
ES_USER = os.environ.get("ES_USER", "elastic")
ES_PASSWORD = os.environ["ES_PASSWORD"]

DATA_STREAM = "logs-webtraffic-default"
INGEST_PIPELINE = "logs-webtraffic-pipeline"
HOST_HOSTNAME = "shop.example.com"

DEFAULT_LOG_PATH = "logs/access.log"
DEFAULT_BATCH_SIZE = 100
DEFAULT_FLUSH_INTERVAL = 2.0  # seconds

# ── Combined Log Format parser ─────────────────────────────────────────────────

# Extended Combined Log Format with response time (ms) as final field
_CLF_PATTERN = re.compile(
    r'(?P<client_ip>\S+) '          # client IP
    r'\S+ \S+ '                     # ident, authuser (ignored)
    r'\[(?P<timestamp>[^\]]+)\] '   # timestamp
    r'"(?P<method>\S+) '            # HTTP method
    r'(?P<path>\S+) '               # request path
    r'(?P<http_version>[^"]+)" '    # HTTP version
    r'(?P<status>\d{3}) '           # status code
    r'(?P<resp_bytes>\S+) '         # response bytes ("-" = 0)
    r'"(?P<referrer>[^"]*)" '       # referrer
    r'"(?P<user_agent>[^"]*)"'      # user agent
    r'(?: (?P<duration_ms>\d+))?'   # optional response time (ms)
)

_TIMESTAMP_FORMAT = "%d/%b/%Y:%H:%M:%S %z"


def parse_clf_line(line: str) -> dict | None:
    line = line.strip()
    if not line:
        return None

    match = _CLF_PATTERN.match(line)
    if not match:
        return None

    g = match.groupdict()

    try:
        ts = datetime.strptime(g["timestamp"], _TIMESTAMP_FORMAT)
    except ValueError:
        ts = datetime.now(timezone.utc)

    status = int(g["status"])
    resp_bytes = 0 if g["resp_bytes"] == "-" else int(g["resp_bytes"])
    duration_ns = int(g["duration_ms"]) * 1_000_000 if g.get("duration_ms") else None

    # Derive log.level from status code
    if status >= 500:
        log_level = "error"
    elif status >= 400:
        log_level = "warn"
    else:
        log_level = "info"

    doc: dict = {
        "@timestamp": ts.isoformat(),
        "message": line,
        "event": {
            "dataset": "webtraffic.access",
            "module": "webtraffic",
            # outcome is set by the ingest pipeline script processor
        },
        "http": {
            "request": {
                "method": g["method"].upper(),
                "referrer": g["referrer"] if g["referrer"] != "-" else None,
            },
            "response": {
                "status_code": status,
                "bytes": resp_bytes,
            },
            "version": g["http_version"].replace("HTTP/", ""),
        },
        "url": {
            "path": g["path"],
            "domain": HOST_HOSTNAME,
            "full": f"http://{HOST_HOSTNAME}{g['path']}",
        },
        "client": {
            "ip": g["client_ip"],
        },
        "user_agent": {
            "original": g["user_agent"],
        },
        "log": {
            "level": log_level,
            "logger": "access",
        },
        "host": {
            "hostname": HOST_HOSTNAME,
        },
        "tags": ["webtraffic"],
    }

    if duration_ns is not None:
        doc["event"]["duration"] = duration_ns

    # Remove None values to avoid mapping issues
    if doc["http"]["request"]["referrer"] is None:
        del doc["http"]["request"]["referrer"]

    return doc


# ── File tailer ────────────────────────────────────────────────────────────────

def tail_file(path: str) -> Generator[str, None, None]:
    """Yield new lines from a file as they are appended, like `tail -f`."""
    with open(path) as fh:
        # Seek to end so we only process new lines going forward
        fh.seek(0, 2)
        while True:
            line = fh.readline()
            if line:
                yield line
            else:
                time.sleep(0.1)


# ── Bulk indexing ──────────────────────────────────────────────────────────────

def bulk_actions(docs: list[dict]) -> list[dict]:
    return [
        {
            "_index": DATA_STREAM,
            "_op_type": "create",
            "pipeline": INGEST_PIPELINE,
            **doc,
        }
        for doc in docs
    ]


def flush(client: Elasticsearch, buffer: list[dict]) -> int:
    if not buffer:
        return 0
    actions = bulk_actions(buffer)
    success, errors = helpers.bulk(client, actions, raise_on_error=False, stats_only=False)
    if errors:
        for err in errors[:3]:
            print(f"  Index error: {err}", file=sys.stderr)
    return success


# ── Entry point ────────────────────────────────────────────────────────────────

def main() -> None:
    parser = argparse.ArgumentParser(description="Tail access log and ingest into Elasticsearch")
    parser.add_argument("--log", default=DEFAULT_LOG_PATH, help="Path to access log file")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE)
    parser.add_argument("--flush-interval", type=float, default=DEFAULT_FLUSH_INTERVAL,
                        help="Max seconds between flushes")
    args = parser.parse_args()

    client = Elasticsearch(
        ES_HOST,
        basic_auth=(ES_USER, ES_PASSWORD),
        request_timeout=30,
    )

    # Verify connectivity
    try:
        info = client.info()
        print(f"Connected to Elasticsearch {info['version']['number']}")
    except Exception as exc:
        print(f"Cannot connect to Elasticsearch: {exc}", file=sys.stderr)
        sys.exit(1)

    print(f"Tailing {args.log} → {DATA_STREAM}")
    print(f"Batch size: {args.batch_size} | Flush interval: {args.flush_interval}s")

    buffer: list[dict] = []
    last_flush = time.monotonic()
    total_indexed = 0
    total_parse_errors = 0

    for raw_line in tail_file(args.log):
        doc = parse_clf_line(raw_line)
        if doc is None:
            total_parse_errors += 1
            continue

        buffer.append(doc)

        elapsed = time.monotonic() - last_flush
        if len(buffer) >= args.batch_size or elapsed >= args.flush_interval:
            indexed = flush(client, buffer)
            total_indexed += indexed
            print(f"Flushed {indexed}/{len(buffer)} docs | Total: {total_indexed} | Parse errors: {total_parse_errors}")
            buffer.clear()
            last_flush = time.monotonic()


if __name__ == "__main__":
    main()
