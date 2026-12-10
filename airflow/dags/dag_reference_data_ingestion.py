"""Airflow DAG to load static reference CSVs (airports, aircraft) into Iceberg Bronze via Trino."""

from __future__ import annotations

import csv
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from trino.dbapi import connect

SEED_DIR = Path(os.getenv("SEED_DATA_DIR", "/opt/airflow/data/seed"))


def _trino_conn():
    return connect(
        host=os.getenv("TRINO_HOST", "trino"),
        port=int(os.getenv("TRINO_PORT", "8080")),
        user=os.getenv("TRINO_USER", "admin"),
        catalog=os.getenv("TRINO_CATALOG", "iceberg"),
        schema="bronze",
    )


def _sql_str(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


def load_reference_tables() -> None:
    conn = _trino_conn()
    cur = conn.cursor()
    cur.execute("CREATE SCHEMA IF NOT EXISTS iceberg.bronze")

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS iceberg.bronze.ref_airports (
            iata_code VARCHAR,
            icao_code VARCHAR,
            airport_name VARCHAR,
            city VARCHAR,
            country VARCHAR,
            latitude DOUBLE,
            longitude DOUBLE,
            timezone VARCHAR,
            loaded_at TIMESTAMP(6) WITH TIME ZONE
        )
        """
    )
    cur.execute("DELETE FROM iceberg.bronze.ref_airports")

    with (SEED_DIR / "airports.csv").open(newline="", encoding="utf-8") as handle:
        airport_rows = list(csv.DictReader(handle))

    if airport_rows:
        values = ",\n".join(
            f"({_sql_str(r['iata_code'])}, {_sql_str(r['icao_code'])}, "
            f"{_sql_str(r['airport_name'])}, {_sql_str(r['city'])}, "
            f"{_sql_str(r['country'])}, {float(r['latitude'])}, {float(r['longitude'])}, "
            f"{_sql_str(r['timezone'])}, CURRENT_TIMESTAMP)"
            for r in airport_rows
        )
        cur.execute(f"INSERT INTO iceberg.bronze.ref_airports VALUES {values}")

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS iceberg.bronze.ref_aircraft (
            icao24 VARCHAR,
            registration VARCHAR,
            manufacturer VARCHAR,
            model VARCHAR,
            operator VARCHAR,
            operator_icao VARCHAR,
            owner VARCHAR,
            built_year INTEGER,
            loaded_at TIMESTAMP(6) WITH TIME ZONE
        )
        """
    )
    cur.execute("DELETE FROM iceberg.bronze.ref_aircraft")

    with (SEED_DIR / "aircraft_metadata.csv").open(newline="", encoding="utf-8") as handle:
        aircraft_rows = list(csv.DictReader(handle))

    if aircraft_rows:
        values = ",\n".join(
            f"({_sql_str(r['icao24'].strip().lower())}, {_sql_str(r['registration'])}, "
            f"{_sql_str(r['manufacturer'])}, {_sql_str(r['model'])}, "
            f"{_sql_str(r['operator'])}, {_sql_str(r['operator_icao'])}, "
            f"{_sql_str(r['owner'])}, {int(r['built_year'])}, CURRENT_TIMESTAMP)"
            for r in aircraft_rows
        )
        cur.execute(f"INSERT INTO iceberg.bronze.ref_aircraft VALUES {values}")

    conn.close()


with DAG(
    dag_id="dag_reference_data_ingestion",
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    description="Load static airports and aircraft metadata CSVs into Iceberg Bronze.",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["lakehouse", "bronze", "reference"],
) as dag:
    PythonOperator(
        task_id="load_reference_tables",
        python_callable=load_reference_tables,
    )
