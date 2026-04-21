# elastic-log-pipeline

A production-style log ingestion and observability pipeline built on the Elastic Stack. A Python log generator simulates web application traffic, and a separate ingester parses each line into [ECS](https://www.elastic.co/guide/en/ecs/current/index.html)-compliant documents and bulk-indexes them into Elasticsearch via a data stream. A Kibana dashboard visualizes the ingested data in real time.

![Dashboard](docs/dashboard.png)

---

## Elastic concepts demonstrated

| Concept | Where |
|---|---|
| **ECS (Elastic Common Schema)** | All documents use standard ECS fields: `http.*`, `url.*`, `client.*`, `user_agent.*`, `event.*`, `log.*` |
| **Data streams** | Logs land in `logs-webtraffic-default`, a time-series data stream with auto-managed backing indices |
| **ILM (Index Lifecycle Management)** | Hot → Warm (3 days, shrink + forcemerge) → Cold (7 days) → Delete (30 days) |
| **Index templates + component templates** | Mappings and settings defined as separate component templates, composed into one index template |
| **Ingest pipeline** | Enriches every document with GeoIP lookup, user-agent parsing, and `event.outcome` classification via a Painless script |
| **Strict mappings** | `"dynamic": "strict"` on all document mappings — no surprise field explosions |
| **Bulk indexing** | Ingester batches documents and flushes via the Elasticsearch bulk API |
| **Kibana Lens dashboards** | Five panels created programmatically via the Kibana Saved Objects API |

---

## Architecture

```
┌─────────────────────┐        logs/access.log        ┌─────────────────────┐
│   log_generator.py  │ ─────────────────────────────► │    ingester.py      │
│                     │    Combined Log Format          │                     │
│  Simulates web app  │                                 │  Parses → ECS docs  │
│  traffic at N req/s │                                 │  Bulk indexes       │
└─────────────────────┘                                 └────────┬────────────┘
                                                                 │ bulk create
                                                                 ▼
                                                  ┌──────────────────────────┐
                                                  │      Elasticsearch       │
                                                  │                          │
                                                  │  Ingest pipeline         │
                                                  │  ├─ user-agent parse     │
                                                  │  ├─ GeoIP enrich         │
                                                  │  └─ event.outcome set    │
                                                  │                          │
                                                  │  Data stream             │
                                                  │  logs-webtraffic-default │
                                                  │                          │
                                                  │  ILM policy              │
                                                  │  hot → warm → cold → del │
                                                  └──────────────┬───────────┘
                                                                 │
                                                                 ▼
                                                  ┌──────────────────────────┐
                                                  │         Kibana           │
                                                  │                          │
                                                  │  Requests over time      │
                                                  │  Status code breakdown   │
                                                  │  HTTP method split       │
                                                  │  Avg response time       │
                                                  │  Top URL paths           │
                                                  └──────────────────────────┘
```

---

## Project structure

```
elastic-log-pipeline/
├── docker-compose.yml                    # Elasticsearch 8.13 + Kibana 8.13
├── requirements.txt
├── .env.example                          # Copy to .env and fill in credentials
├── config/
│   ├── ilm_policy.json                   # ILM: hot/warm/cold/delete phases
│   ├── component_template_mappings.json  # ECS field mappings (strict)
│   ├── component_template_settings.json  # ILM link, shard/replica settings
│   ├── index_template.json               # Composes both component templates
│   └── ingest_pipeline.json              # GeoIP, user-agent, event.outcome
├── generator/
│   └── log_generator.py                  # Writes Combined Log Format to file
├── ingester/
│   ├── pipeline_setup.py                 # One-time Elasticsearch bootstrap
│   └── ingester.py                       # Tails log, parses ECS, bulk indexes
└── kibana/
    └── kibana_setup.py                   # Creates data view + dashboard via API
```

---

## Quick start

### Prerequisites
- Docker + Docker Compose
- Python 3.11+

### 1. Clone and configure

```bash
git clone https://github.com/aczaus/elastic-log-pipeline.git
cd elastic-log-pipeline
cp .env.example .env          # credentials are pre-filled for local dev
```

### 2. Start the stack

```bash
docker compose up -d
```

Wait ~60 seconds for Elasticsearch to become healthy, then set the `kibana_system` password (required on first boot):

```bash
curl -s -u elastic:changeme \
  -X POST "http://localhost:9200/_security/user/kibana_system/_password" \
  -H "Content-Type: application/json" \
  -d '{"password": "changeme"}'
```

### 3. Install Python dependencies

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 4. Bootstrap Elasticsearch resources

Creates the ILM policy, component templates, index template, ingest pipeline, and data stream:

```bash
python3 ingester/pipeline_setup.py
```

### 5. Create the Kibana dashboard

```bash
python3 kibana/kibana_setup.py
```

### 6. Generate traffic and ingest

Run both in separate terminals:

```bash
# Terminal 1 — generate synthetic web traffic
python3 generator/log_generator.py --output logs/access.log --rate 10

# Terminal 2 — tail the log file and ship to Elasticsearch
python3 ingester/ingester.py --log logs/access.log
```

### 7. Open Kibana

Navigate to `http://localhost:5601` (login: `elastic` / `changeme`), then open the **Web Traffic Log Pipeline** dashboard. Set the time picker to **Last 15 minutes**.

---

## How it works

### Log generator

`log_generator.py` writes synthetic Apache Combined Log Format entries to a file at a configurable rate. The traffic profile includes realistic endpoint distribution, HTTP status codes (including intentional 4xx/5xx errors), multiple user agents (browsers + bots), and IP addresses spread across several geographic regions.

### ECS mapping

Every log line is parsed into ECS fields before indexing. For example, a raw log line:

```
54.236.12.34 - - [21/Apr/2026:03:00:00 +0000] "GET /api/products HTTP/1.1" 200 4096 "-" "Mozilla/5.0 ..." 142
```

becomes:

```json
{
  "@timestamp": "2026-04-21T03:00:00+00:00",
  "http": { "request": { "method": "GET" }, "response": { "status_code": 200, "bytes": 4096 }, "version": "1.1" },
  "url": { "path": "/api/products", "domain": "shop.example.com" },
  "client": { "ip": "54.236.12.34" },
  "user_agent": { "original": "Mozilla/5.0 ..." },
  "event": { "duration": 142000000, "dataset": "webtraffic.access" },
  "log": { "level": "info" }
}
```

### Ingest pipeline

The pipeline runs three processors on every document before it lands in the data stream:

1. **`user_agent`** — parses `user_agent.original` into structured `user_agent.name`, `user_agent.os.*`, and `user_agent.device.*` fields
2. **`geoip`** — enriches `client.ip` with `client.geo.country_name`, `client.geo.city_name`, and `client.geo.location` (geo_point)
3. **Painless script** — sets `event.outcome` to `success` (2xx/3xx), `failure` (4xx/5xx), or `unknown`

### Data stream and ILM

Logs land in the `logs-webtraffic-default` data stream. The backing index rolls over daily or at 5 GB. The ILM policy then moves indices through warm (shrink to 1 shard, force-merge to 1 segment) → cold (deprioritized) → delete at 30 days.

---

## Configuration

All connection settings are in `.env`:

| Variable | Default | Description |
|---|---|---|
| `ES_HOST` | `http://localhost:9200` | Elasticsearch URL |
| `ES_USER` | `elastic` | Elasticsearch username |
| `ES_PASSWORD` | `changeme` | Elasticsearch password |
| `KIBANA_HOST` | `http://localhost:5601` | Kibana URL |

---

## Related projects

- [elastic-search-api](https://github.com/aczaus/elastic-search-api) — full-text horror movie search API with custom analyzers, aggregations, and autocomplete
