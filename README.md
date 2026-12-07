# Sydney Transit Live Delays Pipeline 🚌🚆🚇

An end-to-end data pipeline that ingests **real-time GTFS-realtime feeds** from Transport for NSW (buses, Sydney Trains and Sydney Metro) every 30 minutes, models them through a **medallion architecture** on Databricks + dbt, and serves two dashboards:

- **Punctuality** – daily on-time % by route and mode
- **Live now** – which routes are running late *right now* (e.g. "T1 is delayed")

<img width="701" height="364" alt="image" src="https://github.com/user-attachments/assets/66a0626f-c12e-464c-81be-66a8fe879719" />


---

## Architecture

```
TfNSW GTFS-realtime API (protobuf)
        │   buses · sydneytrains · metro
        ▼
┌───────────────────────── Databricks job: transit_pipeline ─────────────────────────┐
│                                                                                    │
│  fetch  ──►  Unity Catalog volume  ──►  bronze  ──►  silver                         │
│  (Python,    /landing/trip_updates/     (Auto Loader,  (dedup: latest observation   │
│   secrets)   <mode>/*.jsonl              Delta + audit   per trip/stop, Sydney time) │
│                                          columns)                                  │
└────────────────────────────────────────────────────────────────────────────────────┘
        │
        ▼
dbt Cloud (gold, schema transit_gold)
  • gold_route_ontime  – table: on-time % per day/mode/route
  • live_delays        – view: next stop + current delay of every running trip
  • dim_routes (source) – route names from GTFS static
        │
        ▼
Databricks AI/BI dashboard  (Punctuality page + Live now page)
```

Schedule: every 30 min, 06:10–23:40 Sydney time (Quartz `0 10/30 6-23 * * ?`, Australia/Sydney).

---

## Tech stack

| Area | Tools |
|---|---|
| Ingestion | Python, `requests`, `gtfs-realtime-bindings` (protobuf) |
| Storage / compute | Databricks Free Edition (serverless), Unity Catalog volumes, Delta Lake |
| Bronze | Spark Structured Streaming + Auto Loader (`cloudFiles`, `availableNow`) |
| Silver | Spark SQL (`ROW_NUMBER` dedup, timezone handling, safe date parsing) |
| Gold | dbt Cloud: models, sources, generic + singular tests, prod deploy job |
| Orchestration | Databricks Jobs (`fetch → bronze → silver`), dbt Cloud job |
| Secrets | Databricks secret scope, GitHub/Codespaces secrets |
| Streaming demo | Kafka (Docker, KRaft) + PySpark Structured Streaming |
| CI | GitHub Actions: Ruff lint + `py_compile` on every pull request |
| BI | Databricks AI/BI dashboards |

---

## Data layers

**Bronze – `workspace.transit.bronze_trip_updates`**
Raw stop-level trip updates from all three feeds, appended incrementally with Auto Loader. Audit columns `_ingested_at`, `_source_file`.

**Silver – `workspace.transit.silver_stop_delays`**
- Keeps only the latest observation per `mode, trip_id, start_date, stop_sequence`
- Converts epoch seconds to Sydney local time
- Decodes `schedule_relationship` (SCHEDULED / SKIPPED / NO_DATA)
- Handles trains' empty `start_date` with `try_to_date` + fallback to the feed date

**Gold (dbt) – `workspace.transit_gold`**
- `gold_route_ontime` – on-time = arrival between 1 min early and 5 min late
- `live_delays` – for the latest snapshot, each running trip's next upcoming stop and its delay, joined to route names
- Tests: `not_null`, `accepted_values` on `mode`, singular test that `on_time_pct` is between 0 and 100

---

## Dashboards

**Punctuality page** – on-time % trend, worst routes (weighted by stops observed), on-time % by mode.

**Live now page**
- Counter: trips running late now (bus 5+ min, rail 2+ min)
- Top 10 late routes per mode
- Network status table: trips running, trips late, worst delay, snapshot time
- Detail table of late trips with next stop and arrival time

---

## Streaming demo (Kafka + Spark)

Alongside the batch pipeline, `src/produce_feed.py` publishes trip updates to a local Kafka topic (`bus-trip-updates`, keyed by `trip_id`), and `src/stream_consumer.py` reads them with Spark Structured Streaming (30-second micro-batches, checkpointed) and writes JSON files ready for the bronze layer.

```bash
docker run -d --name kafka -p 9092:9092 apache/kafka:latest
pip install -r requirements-streaming.txt
python src/produce_feed.py
python src/stream_consumer.py
```

---

## Repository layout

```
.github/workflows/
  ci.yml              # Ruff + py_compile on pull requests
  fetch_feed.yml      # manual fetch + upload (workflow_dispatch)
src/
  fetch_feed.py       # fetch 3 GTFS-rt feeds -> landing/trip_updates/<mode>/
  load_routes.py      # GTFS static routes.txt -> routes.csv (dim_routes)
  produce_feed.py     # Kafka producer
  stream_consumer.py  # Spark Structured Streaming consumer
dbt/
  models/sources.yml
  models/gold/        # gold_route_ontime, live_delays, schema.yml
  tests/              # singular tests
requirements.txt
requirements-streaming.txt
```

Databricks notebooks (`00_fetch_feeds`, `01_bronze_trip_updates`, `02_silver_stop_delays`) live in the Databricks workspace.

---

## Design decisions and lessons learned

- **Moved scheduling from GitHub Actions to Databricks Jobs.** GitHub's scheduled workflows were frequently delayed or skipped, which made the "live" page hours old. Running fetch as the first task of the Databricks job made freshness reliable.
- **Auto Loader with `availableNow`** gives incremental, exactly-once file ingestion without an always-on cluster – a good fit for a free serverless tier.
- **Per-mode landing folders** (`trip_updates/buses|sydneytrains|metro`) instead of mixing feeds, so each mode can be reprocessed independently.
- **Different lateness thresholds per mode** (bus 5 min, rail 2 min) because a 5-minute threshold hid all rail delays.
- **Live data as a dbt view, history as a table** – the live page always reflects the latest silver snapshot without a rebuild.

## Known limitations / next steps

- Bus route long names are not loaded yet (the bus GTFS static file is large).
- Some train stops have no predicted arrival time; these are excluded from live delays.
- Very large delays (2h+) are filtered out as likely data anomalies.
- Next: add bus route names, stop names (`stops.txt`), and alerting when a line goes above a delay threshold.
