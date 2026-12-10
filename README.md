# Flight Tracking System

End-to-end real-time and batch aviation analytics platform built on a local **Medallion Lakehouse** (`Redpanda` + `Spark Structured Streaming` + `Apache Iceberg` + `Trino` + `dbt` + `Airflow` + `Streamlit`).

## Overview

**Flight Tracking System** is a local real-time flight tracking and aviation analytics platform built on a **Medallion Lakehouse** architecture. It ingests live or simulated ADS-B aircraft telemetry, flags in-flight anomalies as they happen (emergency squawks, rapid descents, holding patterns), quarantines malformed payloads into a Dead Letter Queue, and serves curated flight metrics, airspace congestion trends, and Iceberg time-travel history.

Events flow from the OpenSky Network API or Chaos Simulator through a **Pydantic**-validated **Redpanda** producer into **Spark Structured Streaming**, which persists Bronze raw/DLQ tables, deduplicated Silver states (`MERGE INTO`), and real-time alerts onto **Apache Iceberg** (backed by **MinIO**). **Airflow** orchestrates **dbt-trino** transformations (Star Schema marts, SCD Type 2 aircraft snapshots, and data quality audit logs) alongside Iceberg compaction, while **Streamlit** queries **Trino** directly to power a live radar map and platform health inspector.


## Usage

**Prerequisites:** Docker Engine + Docker Compose (or Podman + `docker-compose` with `podman.socket` enabled) and at least 16 GB host RAM (~8.5 GB used when the full stack is active).

### 1. Start the platform and run the streaming pipeline

```bash
# Configure environment variables and start all services
cp .env.example .env
make up-all

# Load static airport/aircraft reference tables and launch the 5 Spark streaming queries
make seed-ref
make stream-start
```

In a second terminal, stream simulated flight telemetry with injected schema faults, late events, `Squawk 7700`, rapid descents, and holding patterns (or switch to live OpenSky data):

```bash
# Deterministic demo mode (recommended for offline demos)
make produce-chaos

# Or ingest live ADS-B data from OpenSky Network
make produce-live
```

### 2. Build Gold marts and run data quality tests

After ~30 seconds of streaming, materialize the SCD Type 2 snapshot, Star Schema marts, and dbt tests (or trigger `dag_lakehouse_dbt_pipeline` in Airflow):

```bash
make dbt-snapshot
make dbt-run
make dbt-test
```

### 3. Explore key capabilities

Simulate an aircraft operator transfer to generate a new **SCD Type 2** history row in `iceberg.gold.dim_aircraft`:

```bash
make simulate-aircraft-transfer
```

Query Iceberg snapshots and **Time Travel** directly through Trino:

```sql
-- Inspect snapshot history on the Silver table
SELECT snapshot_id, committed_at, operation
FROM iceberg.silver."flight_states_clean$snapshots"
ORDER BY committed_at DESC;

-- Compare row counts across two snapshots
SELECT count(*) FROM iceberg.silver.flight_states_clean FOR VERSION AS OF <snapshot_id>;
```

Stop all containers while preserving MinIO/Postgres/Redpanda volumes:

```bash
make down
```

### Web Interfaces

| Service | URL | Credentials / Purpose |
| :--- | :--- | :--- |
| **Streamlit Dashboard** | `http://localhost:8501` | Live Radar & Alerts, Gold Analytics, DLQ & Time Travel Inspector |
| **Apache Airflow** | `http://localhost:8081` | `admin` / `admin` — `dag_reference_data_ingestion`, `dag_lakehouse_dbt_pipeline`, `dag_iceberg_maintenance` |
| **Redpanda Console** | `http://localhost:8080` | Inspect `flights.raw`, `flights.raw.dlq`, `flights.alerts` & consumer lag |
| **MinIO Console** | `http://localhost:9001` | `minioadmin` / `minioadmin` — Browse Parquet & Iceberg metadata in `lakehouse` |
| **Trino UI** | `http://localhost:8082` | Monitor live SQL queries from dbt and Streamlit |
