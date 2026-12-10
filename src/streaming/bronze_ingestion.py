"""Independent Spark Structured Streaming job for Bronze raw ingestion & Defense-in-Depth DLQ."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from src.common.config import Settings, get_settings
from src.streaming.spark_session import (
    FLIGHT_STATE_SPARK_SCHEMA,
    create_spark_session,
    ensure_namespaces_and_tables,
    valid_flight_condition,
)


def start_stream(spark: SparkSession, cfg: Settings) -> StreamingQuery:
    """Start the Bronze ingestion & Defense-in-Depth DLQ streaming query."""
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.redpanda_bootstrap_servers)
        .option("subscribe", cfg.topic_raw)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("groupIdPrefix", "cg-bronze")
        .load()
    )

    parsed_df = kafka_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_payload"),
        F.from_json(
            F.col("value").cast("string"),
            FLIGHT_STATE_SPARK_SCHEMA,
            {"mode": "PERMISSIVE"},
        ).alias("data"),
    )

    def process_bronze_batch(batch_df: DataFrame, _batch_id: int) -> None:
        if batch_df.isEmpty():
            return

        is_valid = valid_flight_condition()

        valid_df = (
            batch_df.filter(is_valid)
            .select("data.*")
            .withColumn(
                "ingest_ts",
                F.coalesce(F.to_timestamp("ingest_ts"), F.current_timestamp()),
            )
        )
        if not valid_df.isEmpty():
            valid_df.writeTo("iceberg.bronze.flight_states_raw").append()

        invalid_df = batch_df.filter(~is_valid).select(
            F.coalesce(F.col("kafka_key"), F.lit("unknown")).alias("key"),
            F.to_json(
                F.struct(
                    F.col("raw_payload"),
                    F.lit("Failed Spark Bronze Defense-in-Depth schema/invariant check").alias(
                        "error_reason"
                    ),
                    F.lit("spark_bronze").alias("failed_stage"),
                    F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias(
                        "failed_at"
                    ),
                    F.coalesce(F.col("data.source_mode"), F.lit("unknown")).alias("source_mode"),
                )
            ).alias("value"),
        )
        if not invalid_df.isEmpty():
            (
                invalid_df.write.format("kafka")
                .option("kafka.bootstrap.servers", cfg.redpanda_bootstrap_servers)
                .option("topic", cfg.topic_dlq)
                .save()
            )

    return (
        parsed_df.writeStream.queryName("bronze_ingestion")
        .foreachBatch(process_bronze_batch)
        .option("checkpointLocation", f"{cfg.checkpoint_dir}/bronze")
        .trigger(processingTime="5 seconds")
        .start()
    )


def main() -> None:
    cfg = get_settings()
    spark = create_spark_session("fts-bronze-ingestion", cfg)
    spark.sparkContext.setLogLevel("WARN")
    ensure_namespaces_and_tables(spark)
    query = start_stream(spark, cfg)
    query.awaitTermination()


if __name__ == "__main__":
    main()
