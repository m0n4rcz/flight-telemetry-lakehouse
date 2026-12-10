"""Independent Spark Structured Streaming job for real-time aviation anomaly detection."""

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

EMERGENCY_SQUAWKS = ("7700", "7600", "7500")


def extract_anomalies(df: DataFrame) -> DataFrame:
    """Apply Milestone 1 stateless anomaly rules (Emergency Squawk & Rapid Descent)."""
    squawk_alert = F.when(
        F.col("squawk").isin(*EMERGENCY_SQUAWKS),
        F.struct(
            F.lit("EMERGENCY_SQUAWK").alias("alert_type"),
            F.lit("CRITICAL").alias("severity"),
            F.concat(F.lit("Aircraft transmitting emergency squawk "), F.col("squawk")).alias(
                "description"
            ),
        ),
    )

    descent_alert = F.when(
        (F.col("vertical_rate") < F.lit(-15.0))
        & (F.col("baro_altitude") > F.lit(3000.0))
        & (~F.col("on_ground")),
        F.struct(
            F.lit("RAPID_DESCENT").alias("alert_type"),
            F.lit("HIGH").alias("severity"),
            F.concat(
                F.lit("Rapid descent detected: vertical_rate="),
                F.round(F.col("vertical_rate"), 2).cast("string"),
                F.lit(" m/s at alt="),
                F.round(F.col("baro_altitude"), 0).cast("string"),
                F.lit(" m"),
            ).alias("description"),
        ),
    )

    exploded = (
        df.withColumn("_alerts", F.array_compact(F.array(squawk_alert, descent_alert)))
        .filter(F.size("_alerts") > 0)
        .withColumn("_alert", F.explode("_alerts"))
    )

    return exploded.select(
        F.sha2(
            F.concat_ws(
                "|",
                F.col("icao24"),
                F.col("time_position").cast("string"),
                F.col("_alert.alert_type"),
            ),
            256,
        ).alias("alert_id"),
        F.col("icao24"),
        F.col("callsign"),
        F.col("_alert.alert_type").alias("alert_type"),
        F.col("_alert.severity").alias("severity"),
        F.col("_alert.description").alias("description"),
        F.col("latitude"),
        F.col("longitude"),
        F.col("altitude_ft"),
        F.col("vertical_rate"),
        F.col("squawk"),
        F.col("event_time"),
        F.current_timestamp().alias("alert_ts"),
    )


def start_stream(spark: SparkSession, cfg: Settings) -> StreamingQuery:
    """Start the anomaly detector streaming query."""
    telemetry_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.redpanda_bootstrap_servers)
        .option("subscribe", cfg.topic_raw)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("groupIdPrefix", "cg-alerts")
        .load()
        .select(
            F.from_json(
                F.col("value").cast("string"),
                FLIGHT_STATE_SPARK_SCHEMA,
                {"mode": "PERMISSIVE"},
            ).alias("data")
        )
        .filter(valid_flight_condition())
        .select(
            F.lower(F.trim(F.col("data.icao24"))).alias("icao24"),
            F.nullif(F.upper(F.trim(F.col("data.callsign"))), F.lit("")).alias("callsign"),
            F.col("data.time_position").alias("time_position"),
            F.to_timestamp(F.from_unixtime(F.col("data.time_position"))).alias("event_time"),
            F.col("data.latitude").alias("latitude"),
            F.col("data.longitude").alias("longitude"),
            F.col("data.baro_altitude").alias("baro_altitude"),
            (F.col("data.baro_altitude") * F.lit(3.28084)).alias("altitude_ft"),
            F.col("data.on_ground").alias("on_ground"),
            F.col("data.vertical_rate").alias("vertical_rate"),
            F.nullif(F.trim(F.col("data.squawk")), F.lit("")).alias("squawk"),
        )
    )

    alerts_stream = extract_anomalies(telemetry_stream)

    def publish_alerts_batch(batch_df: DataFrame, _batch_id: int) -> None:
        if batch_df.isEmpty():
            return

        batch_df.persist()
        try:
            batch_df.writeTo("iceberg.silver.flight_alerts").append()

            kafka_out = batch_df.select(
                F.col("icao24").alias("key"),
                F.to_json(F.struct(*[F.col(c) for c in batch_df.columns])).alias("value"),
            )
            (
                kafka_out.write.format("kafka")
                .option("kafka.bootstrap.servers", cfg.redpanda_bootstrap_servers)
                .option("topic", cfg.topic_alerts)
                .save()
            )
        finally:
            batch_df.unpersist()

    return (
        alerts_stream.writeStream.queryName("anomaly_detector")
        .foreachBatch(publish_alerts_batch)
        .option("checkpointLocation", f"{cfg.checkpoint_dir}/alerts")
        .trigger(processingTime="5 seconds")
        .start()
    )


def main() -> None:
    cfg = get_settings()
    spark = create_spark_session("fts-anomaly-detector", cfg)
    spark.sparkContext.setLogLevel("WARN")
    ensure_namespaces_and_tables(spark)
    query = start_stream(spark, cfg)
    query.awaitTermination()


if __name__ == "__main__":
    main()
