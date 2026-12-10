"""Daily Airflow DAG for Apache Iceberg compaction, snapshot expiration, and orphan cleanup."""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from trino.dbapi import connect

logger = logging.getLogger(__name__)

ICEBERG_TABLES = [
    ("bronze", "flight_states_raw", "ingest_ts"),
    ("bronze", "flight_states_dlq", "failed_at"),
    ("silver", "flight_states_clean", "event_time"),
    ("silver", "flight_alerts", "alert_ts"),
]


def _trino_conn():
    return connect(
        host=os.getenv("TRINO_HOST", "trino"),
        port=int(os.getenv("TRINO_PORT", "8080")),
        user=os.getenv("TRINO_USER", "admin"),
        catalog=os.getenv("TRINO_CATALOG", "iceberg"),
        schema="silver",
    )


def _table_exists(cur, schema: str, table: str) -> bool:
    cur.execute(
        f"SELECT count(*) FROM iceberg.information_schema.tables "
        f"WHERE table_schema = '{schema}' AND table_name = '{table}'"
    )
    return cur.fetchone()[0] > 0


def optimize_closed_partitions() -> None:
    """Compact small files only on closed daily partitions to avoid streaming commit contention."""
    conn = _trino_conn()
    cur = conn.cursor()
    for schema, table, part_col in ICEBERG_TABLES:
        if not _table_exists(cur, schema, table):
            logger.info("Skipping optimize for missing table %s.%s", schema, table)
            continue
        sql = (
            f"ALTER TABLE iceberg.{schema}.{table} "
            f"EXECUTE optimize WHERE {part_col} < current_date"
        )
        logger.info("Running: %s", sql)
        cur.execute(sql)
    conn.close()


def expire_snapshots(**context) -> None:
    retention = str(context["params"].get("retention_threshold", "7d"))
    conn = _trino_conn()
    cur = conn.cursor()
    for schema, table, _ in ICEBERG_TABLES:
        if not _table_exists(cur, schema, table):
            continue
        sql = (
            f"ALTER TABLE iceberg.{schema}.{table} "
            f"EXECUTE expire_snapshots(retention_threshold => '{retention}')"
        )
        logger.info("Running: %s", sql)
        cur.execute(sql)
    conn.close()


def remove_orphan_files(**context) -> None:
    retention = str(context["params"].get("retention_threshold", "7d"))
    conn = _trino_conn()
    cur = conn.cursor()
    for schema, table, _ in ICEBERG_TABLES:
        if not _table_exists(cur, schema, table):
            continue
        sql = (
            f"ALTER TABLE iceberg.{schema}.{table} "
            f"EXECUTE remove_orphan_files(retention_threshold => '{retention}')"
        )
        logger.info("Running: %s", sql)
        cur.execute(sql)
    conn.close()


with DAG(
    dag_id="dag_iceberg_maintenance",
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    description="Compact closed Iceberg partitions, expire old snapshots, and remove orphan files.",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    params={"retention_threshold": Param("7d", type="string")},
    tags=["lakehouse", "iceberg", "maintenance"],
) as dag:
    t_optimize = PythonOperator(
        task_id="optimize_closed_partitions",
        python_callable=optimize_closed_partitions,
    )
    t_expire = PythonOperator(
        task_id="expire_snapshots",
        python_callable=expire_snapshots,
    )
    t_orphans = PythonOperator(
        task_id="remove_orphan_files",
        python_callable=remove_orphan_files,
    )

    t_optimize >> t_expire >> t_orphans
