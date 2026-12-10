"""Independent Spark Structured Streaming job detecting holding patterns via sliding windows."""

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
    """Start the stateful sliding-window HOLDING_PATTERN detector streaming query."""
    telemetry_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.redpanda_bootstrap_servers)
        .option("subscribe", cfg.topic_raw)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("groupIdPrefix", "cg-holding")
        .load()
        .select(
            F.from_json(
                F.col("value").cast("string"),
                FLIGHT_STATE_SPARK_SCHEMA,
                {"mode": "PERMISSIVE"},
            ).alias("data")
        )
        .filter(valid_flight_condition())
        .filter(F.col("data.true_track").isNotNull() & (~F.col("data.on_ground")))
        .select(
            F.lower(F.trim(F.col("data.icao24"))).alias("icao24"),
            F.nullif(F.upper(F.trim(F.col("data.callsign"))), F.lit("")).alias("callsign"),
            F.to_timestamp(F.from_unixtime(F.col("data.time_position"))).alias("event_time"),
            F.col("data.latitude").alias("latitude"),
            F.col("data.longitude").alias("longitude"),
            (F.col("data.baro_altitude") * F.lit(3.28084)).alias("altitude_ft"),
            F.col("data.vertical_rate").alias("vertical_rate"),
            F.nullif(F.trim(F.col("data.squawk")), F.lit("")).alias("squawk"),
            F.col("data.true_track").alias("true_track"),
        )
        .withWatermark("event_time", "10 minutes")
    )

    windowed_alerts = (
        telemetry_stream.groupBy(
            F.window(F.col("event_time"), "10 minutes", "2 minutes").alias("win"),
            F.col("icao24"),
        )
        .agg(
            F.max("callsign").alias("callsign"),
            F.count("*").alias("point_count"),
            F.sum(
                F.when((F.col("true_track") >= 0) & (F.col("true_track") < 90), 1).otherwise(0)
            ).alias("q1"),
            F.sum(
                F.when((F.col("true_track") >= 90) & (F.col("true_track") < 180), 1).otherwise(0)
            ).alias("q2"),
            F.sum(
                F.when((F.col("true_track") >= 180) & (F.col("true_track") < 270), 1).otherwise(0)
            ).alias("q3"),
            F.sum(
                F.when((F.col("true_track") >= 270) & (F.col("true_track") <= 360), 1).otherwise(0)
            ).alias("q4"),
            F.min("latitude").alias("min_lat"),
            F.max("latitude").alias("max_lat"),
            F.min("longitude").alias("min_lon"),
            F.max("longitude").alias("max_lon"),
            F.avg("latitude").alias("latitude"),
            F.avg("longitude").alias("longitude"),
            F.avg("altitude_ft").alias("altitude_ft"),
            F.avg("vertical_rate").alias("vertical_rate"),
            F.max("squawk").alias("squawk"),
            F.max("event_time").alias("event_time"),
        )
        .filter(
            (F.col("point_count") >= 6)
            & (F.col("q1") > 0)
            & (F.col("q2") > 0)
            & (F.col("q3") > 0)
            & (F.col("q4") > 0)
            & ((F.col("max_lat") - F.col("min_lat")) < 0.35)
            & ((F.col("max_lon") - F.col("min_lon")) < 0.35)
        )
        .select(
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("icao24"),
                    F.col("win.start").cast("string"),
                    F.lit("HOLDING_PATTERN"),
                ),
                256,
            ).alias("alert_id"),
            F.col("icao24"),
            F.col("callsign"),
            F.lit("HOLDING_PATTERN").alias("alert_type"),
            F.lit("MEDIUM").alias("severity"),
            F.concat(
                F.lit("Holding pattern detected: 4 compass quadrants circled across "),
                F.col("point_count").cast("string"),
                F.lit(" points"),
            ).alias("description"),
            F.col("latitude"),
            F.col("longitude"),
            F.col("altitude_ft"),
            F.col("vertical_rate"),
            F.col("squawk"),
            F.col("event_time"),
            F.current_timestamp().alias("alert_ts"),
        )
    )

    def publish_holding_batch(batch_df: DataFrame, _batch_id: int) -> None:
        if batch_df.isEmpty():
            return

        deduped = batch_df.dropDuplicates(["alert_id"])
        deduped.persist()
        try:
            deduped.createOrReplaceTempView("holding_alert_updates")
            deduped.sparkSession.sql(
                """
                MERGE INTO iceberg.silver.flight_alerts AS t
                USING holding_alert_updates AS s
                ON t.alert_id = s.alert_id
                WHEN MATCHED THEN UPDATE SET
                    t.description = s.description,
                    t.latitude = s.latitude,
                    t.longitude = s.longitude,
                    t.altitude_ft = s.altitude_ft,
                    t.event_time = s.event_time,
                    t.alert_ts = s.alert_ts
                WHEN NOT MATCHED THEN INSERT *
                """
            )

            kafka_out = deduped.select(
                F.col("icao24").alias("key"),
                F.to_json(F.struct(*[F.col(c) for c in deduped.columns])).alias("value"),
            )
            (
                kafka_out.write.format("kafka")
                .option("kafka.bootstrap.servers", cfg.redpanda_bootstrap_servers)
                .option("topic", cfg.topic_alerts)
                .save()
            )
        finally:
            deduped.unpersist()

    return (
        windowed_alerts.writeStream.queryName("holding_pattern_detector")
        .outputMode("update")
        .foreachBatch(publish_holding_batch)
        .option("checkpointLocation", f"{cfg.checkpoint_dir}/holding")
        .trigger(processingTime="15 seconds")
        .start()
    )


def main() -> None:
    cfg = get_settings()
    spark = create_spark_session("fts-holding-pattern-detector", cfg)
    spark.sparkContext.setLogLevel("WARN")
    ensure_namespaces_and_tables(spark)
    query = start_stream(spark, cfg)
    query.awaitTermination()


if __name__ == "__main__":
    main()
