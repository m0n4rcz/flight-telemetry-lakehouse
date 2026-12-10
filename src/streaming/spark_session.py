"""Shared SparkSession factory, Iceberg DDL bootstrap, and telemetry schemas."""

from __future__ import annotations

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src.common.config import Settings, get_settings

FLIGHT_STATE_SPARK_SCHEMA = StructType(
    [
        StructField("icao24", StringType(), True),
        StructField("callsign", StringType(), True),
        StructField("origin_country", StringType(), True),
        StructField("time_position", LongType(), True),
        StructField("last_contact", LongType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("baro_altitude", DoubleType(), True),
        StructField("on_ground", BooleanType(), True),
        StructField("velocity", DoubleType(), True),
        StructField("true_track", DoubleType(), True),
        StructField("vertical_rate", DoubleType(), True),
        StructField("squawk", StringType(), True),
        StructField("ingest_ts", StringType(), True),
        StructField("source_mode", StringType(), True),
    ]
)

DLQ_SPARK_SCHEMA = StructType(
    [
        StructField("raw_payload", StringType(), True),
        StructField("error_reason", StringType(), True),
        StructField("failed_stage", StringType(), True),
        StructField("failed_at", StringType(), True),
        StructField("source_mode", StringType(), True),
    ]
)


def valid_flight_condition() -> Column:
    """Defense-in-Depth predicate ensuring parsed raw telemetry meets contract invariants."""
    return (
        F.col("data.icao24").isNotNull()
        & F.lower(F.trim(F.col("data.icao24"))).rlike("^[0-9a-f]{6}$")
        & F.col("data.time_position").isNotNull()
        & (F.col("data.time_position") > 0)
        & F.col("data.last_contact").isNotNull()
        & (F.col("data.last_contact") > 0)
        & F.col("data.latitude").between(-90.0, 90.0)
        & F.col("data.longitude").between(-180.0, 180.0)
        & F.col("data.on_ground").isNotNull()
        & (F.col("data.velocity").isNull() | F.col("data.velocity").between(0.0, 400.0))
        & (
            F.col("data.baro_altitude").isNull()
            | F.col("data.baro_altitude").between(-500.0, 20000.0)
        )
    )


def create_spark_session(app_name: str, settings: Settings | None = None) -> SparkSession:
    """Create a SparkSession configured for Iceberg REST catalog on MinIO S3."""
    cfg = settings or get_settings()
    return (
        SparkSession.builder.appName(app_name)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type", "rest")
        .config("spark.sql.catalog.iceberg.uri", cfg.iceberg_rest_uri)
        .config("spark.sql.catalog.iceberg.warehouse", cfg.iceberg_warehouse)
        .config("spark.sql.catalog.iceberg.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.iceberg.s3.endpoint", cfg.minio_endpoint)
        .config("spark.sql.catalog.iceberg.s3.path-style-access", "true")
        .config("spark.sql.catalog.iceberg.s3.access-key-id", cfg.minio_user)
        .config("spark.sql.catalog.iceberg.s3.secret-access-key", cfg.minio_password)
        .config("spark.sql.catalog.iceberg.client.region", "us-east-1")
        .config("spark.sql.defaultCatalog", "iceberg")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def ensure_namespaces_and_tables(spark: SparkSession) -> None:
    """Idempotently create Medallion namespaces and Iceberg tables."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.silver")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.gold")

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS iceberg.bronze.flight_states_raw (
            icao24 STRING,
            callsign STRING,
            origin_country STRING,
            time_position BIGINT,
            last_contact BIGINT,
            longitude DOUBLE,
            latitude DOUBLE,
            baro_altitude DOUBLE,
            on_ground BOOLEAN,
            velocity DOUBLE,
            true_track DOUBLE,
            vertical_rate DOUBLE,
            squawk STRING,
            ingest_ts TIMESTAMP,
            source_mode STRING
        )
        USING iceberg
        PARTITIONED BY (days(ingest_ts))
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS iceberg.bronze.flight_states_dlq (
            raw_payload STRING,
            error_reason STRING,
            failed_stage STRING,
            failed_at TIMESTAMP,
            source_mode STRING
        )
        USING iceberg
        PARTITIONED BY (days(failed_at))
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS iceberg.silver.flight_states_clean (
            icao24 STRING,
            callsign STRING,
            origin_country STRING,
            time_position BIGINT,
            last_contact BIGINT,
            event_time TIMESTAMP,
            longitude DOUBLE,
            latitude DOUBLE,
            baro_altitude DOUBLE,
            altitude_ft DOUBLE,
            on_ground BOOLEAN,
            velocity DOUBLE,
            speed_knots DOUBLE,
            true_track DOUBLE,
            vertical_rate DOUBLE,
            squawk STRING,
            ingest_ts TIMESTAMP,
            source_mode STRING
        )
        USING iceberg
        PARTITIONED BY (days(event_time))
        TBLPROPERTIES (
            'write.merge.mode' = 'merge-on-read',
            'commit.retry.num-retries' = '10'
        )
        """
    )

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS iceberg.silver.flight_alerts (
            alert_id STRING,
            icao24 STRING,
            callsign STRING,
            alert_type STRING,
            severity STRING,
            description STRING,
            latitude DOUBLE,
            longitude DOUBLE,
            altitude_ft DOUBLE,
            vertical_rate DOUBLE,
            squawk STRING,
            event_time TIMESTAMP,
            alert_ts TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (days(alert_ts))
        """
    )
