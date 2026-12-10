"""Hourly Airflow DAG for Silver freshness check, dbt snapshot/run/test, and DQ audit logging."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
from trino.dbapi import connect

DBT_DIR = "/opt/airflow/dbt"
logger = logging.getLogger(__name__)


def _trino_conn():
    return connect(
        host=os.getenv("TRINO_HOST", "trino"),
        port=int(os.getenv("TRINO_PORT", "8080")),
        user=os.getenv("TRINO_USER", "admin"),
        catalog=os.getenv("TRINO_CATALOG", "iceberg"),
        schema="gold",
    )


def _sql_str(val: str) -> str:
    return "'" + val.replace("'", "''") + "'"


def check_silver_freshness() -> None:
    conn = _trino_conn()
    cur = conn.cursor()
    cur.execute(
        "SELECT count(*), max(event_time) FROM iceberg.silver.flight_states_clean"
    )
    row_count, max_ts = cur.fetchone()
    conn.close()
    logger.info("Silver freshness check: rows=%s, max_event_time=%s", row_count, max_ts)


def record_dq_audit_log(**context) -> None:
    results_path = Path(DBT_DIR) / "target" / "run_results.json"
    if not results_path.exists():
        logger.warning("No dbt run_results.json found at %s; skipping audit log.", results_path)
        return

    payload = json.loads(results_path.read_text(encoding="utf-8"))
    results = payload.get("results", [])
    test_results = [r for r in results if str(r.get("unique_id", "")).startswith("test.")]
    if not test_results:
        logger.info("No test results found in run_results.json.")
        return

    dag_run_id = str(context.get("run_id", "manual"))
    conn = _trino_conn()
    cur = conn.cursor()
    cur.execute("CREATE SCHEMA IF NOT EXISTS iceberg.gold")
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS iceberg.gold.dq_audit_log (
            run_id VARCHAR,
            test_unique_id VARCHAR,
            status VARCHAR,
            failures BIGINT,
            execution_time_sec DOUBLE,
            checked_at TIMESTAMP(6) WITH TIME ZONE
        )
        """
    )

    values = ",\n".join(
        f"({_sql_str(dag_run_id)}, {_sql_str(str(r.get('unique_id', 'unknown')))}, "
        f"{_sql_str(str(r.get('status', 'unknown')))}, {int(r.get('failures') or 0)}, "
        f"{float(r.get('execution_time') or 0.0)}, CURRENT_TIMESTAMP)"
        for r in test_results
    )
    cur.execute(f"INSERT INTO iceberg.gold.dq_audit_log VALUES {values}")
    conn.close()
    logger.info("Recorded %d dbt test results to iceberg.gold.dq_audit_log", len(test_results))


with DAG(
    dag_id="dag_lakehouse_dbt_pipeline",
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    description=(
        "Check Silver freshness, run dbt SCD2 snapshot, Gold marts, DQ tests, and audit log."
    ),
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["lakehouse", "dbt", "gold", "data-quality"],
) as dag:
    t_freshness = PythonOperator(
        task_id="check_silver_freshness",
        python_callable=check_silver_freshness,
    )

    t_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"dbt snapshot --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    t_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"dbt run --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    t_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"dbt test --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}",
    )

    t_audit = PythonOperator(
        task_id="record_dq_audit_log",
        python_callable=record_dq_audit_log,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    t_freshness >> t_snapshot >> t_run >> t_test >> t_audit
