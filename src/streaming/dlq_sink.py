"""Independent Spark Structured Streaming job persisting flights.raw.dlq to Iceberg Bronze."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from src.common.config import Settings, get_settings
from src.streaming.spark_session import (
    DLQ_SPARK_SCHEMA,
    create_spark_session,
    ensure_namespaces_and_tables,
)


def start_stream(spark: SparkSession, cfg: Settings) -> StreamingQuery:
    """Start the DLQ sink streaming query."""
    dlq_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.redpanda_bootstrap_servers)
        .option("subscribe", cfg.topic_dlq)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("groupIdPrefix", "cg-dlq")
        .load()
        .select(
            F.from_json(
                F.col("value").cast("string"),
                DLQ_SPARK_SCHEMA,
                {"mode": "PERMISSIVE"},
            ).alias("dlq"),
            F.col("value").cast("string").alias("fallback_payload"),
        )
        .select(
            F.coalesce(F.col("dlq.raw_payload"), F.col("fallback_payload")).alias("raw_payload"),
            F.coalesce(F.col("dlq.error_reason"), F.lit("Unparseable DLQ message")).alias(
                "error_reason"
            ),
            F.coalesce(F.col("dlq.failed_stage"), F.lit("producer")).alias("failed_stage"),
            F.coalesce(F.to_timestamp("dlq.failed_at"), F.current_timestamp()).alias("failed_at"),
            F.coalesce(F.col("dlq.source_mode"), F.lit("unknown")).alias("source_mode"),
        )
    )

    return (
        dlq_stream.writeStream.queryName("dlq_sink")
        .format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", f"{cfg.checkpoint_dir}/dlq_sink")
        .trigger(processingTime="10 seconds")
        .toTable("iceberg.bronze.flight_states_dlq")
    )


def main() -> None:
    cfg = get_settings()
    spark = create_spark_session("fts-dlq-sink", cfg)
    spark.sparkContext.setLogLevel("WARN")
    ensure_namespaces_and_tables(spark)
    query = start_stream(spark, cfg)
    query.awaitTermination()


if __name__ == "__main__":
    main()
