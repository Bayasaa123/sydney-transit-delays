# 🚌 Sydney Bus Punctuality Pipeline

An end-to-end data pipeline that collects live Sydney bus data from the
Transport for NSW Open Data API and measures on-time performance by route.

## Architecture

```mermaid
flowchart LR
    A[TfNSW GTFS-realtime API] -->|GitHub Actions<br/>every 30 min| B[Landing volume<br/>JSON]
    A -->|Python producer| K[Kafka topic<br/>bus-trip-updates]
    K -->|Spark Structured<br/>Streaming| B
    B -->|Auto Loader| C[Bronze]
    C -->|Databricks Job| D[Silver]
    D -->|dbt Cloud| E[Gold]
    E --> F[Dashboard]
```

## Tech stack
Python · GitHub Actions · Databricks (Auto Loader, Delta, Jobs, Unity Catalog)
· dbt Cloud · Databricks AI/BI · GTFS-realtime (protobuf) · Kafka · Spark Structured Streaming

## How it works
| Layer | What happens |
|---|---|
| **Ingest** | `src/fetch_feed.py` calls the API, decodes protobuf, flattens nested trips into one row per stop, and writes JSON Lines |
| **Bronze** | Auto Loader loads only new files (checkpointed, idempotent) and adds audit columns |
| **Silver** | Deduplicates snapshots with `ROW_NUMBER()` to keep the latest observation per trip/stop, then converts timestamps to Sydney time |
| **Gold** | A dbt model computes weighted on-time % (on time = 1 min early to 5 min late), with generic and singular tests |
| **Orchestration** | GitHub Actions (fetch) → Databricks Job (bronze → silver) → dbt Cloud job (gold) |
| **CI** | Ruff lint and a compile check on every pull request |
| **Streaming** | `produce_feed.py` sends each stop as a Kafka event (key = trip_id); `stream_consumer.py` (Spark Structured Streaming) parses JSON, filters bad events, and writes micro-batches with a checkpoint |

## First findings (Dec 2026, early data)
- Network on-time performance: **~81%**
- Least punctual route: **308**, on time at **~27%** of observed stops
- Some routes run *early*, which counts as not on time, because riders miss the bus

## Design decisions
- **Batch first, streaming later:** a simple, reliable path before adding Kafka
- **Weighted percentages**, not an average of averages, so big routes count properly
- **Exclude `NO_DATA` stops**: trips that haven't started yet would inflate on-time %

## Roadmap
- [ ] Join GTFS static data for route names and stop locations
- [x] Kafka + Spark Structured Streaming for real-time ingestion
- [ ] Compress landing files (gzip)
