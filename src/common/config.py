"""Environment-driven configuration for ingestion and streaming components."""

from __future__ import annotations

import os
from dataclasses import dataclass

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass


@dataclass(frozen=True)
class Settings:
    """Runtime settings loaded from environment variables with safe defaults."""

    redpanda_bootstrap_servers: str = os.getenv("REDPANDA_BOOTSTRAP_SERVERS", "redpanda:9092")
    topic_raw: str = os.getenv("KAFKA_TOPIC_RAW", "flights.raw")
    topic_dlq: str = os.getenv("KAFKA_TOPIC_DLQ", "flights.raw.dlq")
    topic_alerts: str = os.getenv("KAFKA_TOPIC_ALERTS", "flights.alerts")

    minio_endpoint: str = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_user: str = os.getenv("MINIO_ROOT_USER", "minioadmin")
    minio_password: str = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
    minio_bucket: str = os.getenv("MINIO_BUCKET", "lakehouse")

    iceberg_rest_uri: str = os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181")
    iceberg_warehouse: str = os.getenv("ICEBERG_WAREHOUSE", "s3://lakehouse/warehouse")
    checkpoint_dir: str = os.getenv("SPARK_CHECKPOINT_DIR", "/opt/spark/checkpoints")

    opensky_lamin: float = float(os.getenv("OPENSKY_LAMIN", "8.0"))
    opensky_lomin: float = float(os.getenv("OPENSKY_LOMIN", "102.0"))
    opensky_lamax: float = float(os.getenv("OPENSKY_LAMAX", "24.0"))
    opensky_lomax: float = float(os.getenv("OPENSKY_LOMAX", "110.0"))
    opensky_username: str | None = os.getenv("OPENSKY_USERNAME") or None
    opensky_password: str | None = os.getenv("OPENSKY_PASSWORD") or None


def get_settings() -> Settings:
    """Return an immutable Settings instance."""
    return Settings()
