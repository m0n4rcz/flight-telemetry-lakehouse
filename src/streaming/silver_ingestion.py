"""Independent Spark Structured Streaming job for Silver deduplicated Iceberg MERGE."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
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
    """Start the Silver Watermark + Deduplication + MERGE INTO streaming query."""
    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.redpanda_bootstrap_servers)
        .option("subscribe", cfg.topic_raw)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("groupIdPrefix", "cg-silver")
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
            F.col("data.origin_country").alias("origin_country"),
            F.col("data.time_position").alias("time_position"),
            F.col("data.last_contact").alias("last_contact"),
            F.to_timestamp(F.from_unixtime(F.col("data.time_position"))).alias("event_time"),
            F.col("data.longitude").alias("longitude"),
            F.col("data.latitude").alias("latitude"),
            F.col("data.baro_altitude").alias("baro_altitude"),
            (F.col("data.baro_altitude") * F.lit(3.28084)).alias("altitude_ft"),
            F.col("data.on_ground").alias("on_ground"),
            F.col("data.velocity").alias("velocity"),
            (F.col("data.velocity") * F.lit(1.94384)).alias("speed_knots"),
            F.col("data.true_track").alias("true_track"),
            F.col("data.vertical_rate").alias("vertical_rate"),
            F.nullif(F.trim(F.col("data.squawk")), F.lit("")).alias("squawk"),
            F.coalesce(F.to_timestamp(F.col("data.ingest_ts")), F.current_timestamp()).alias(
                "ingest_ts"
            ),
            F.coalesce(F.col("data.source_mode"), F.lit("unknown")).alias("source_mode"),
        )
        .withWatermark("event_time", "10 minutes")
    )

    def upsert_silver_batch(batch_df: DataFrame, _batch_id: int) -> None:
        if batch_df.isEmpty():
            return

        dedup_window = Window.partitionBy("icao24", "time_position").orderBy(
            F.col("ingest_ts").desc()
        )
        deduped = (
            batch_df.withColumn("_rn", F.row_number().over(dedup_window))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )
        if deduped.isEmpty():
            return

        bounds = deduped.agg(
            F.min("event_time").alias("min_ts"),
            F.max("event_time").alias("max_ts"),
        ).collect()[0]
        min_ts = bounds["min_ts"].strftime("%Y-%m-%d %H:%M:%S")
        max_ts = bounds["max_ts"].strftime("%Y-%m-%d %H:%M:%S")

        deduped.createOrReplaceTempView("silver_batch_updates")
        batch_df.sparkSession.sql(
            f"""
            MERGE INTO iceberg.silver.flight_states_clean AS t
            USING silver_batch_updates AS s
            ON t.event_time >= TIMESTAMP '{min_ts}'
               AND t.event_time <= TIMESTAMP '{max_ts}'
               AND t.icao24 = s.icao24
               AND t.time_position = s.time_position
            WHEN MATCHED THEN UPDATE SET
                t.callsign = s.callsign,
                t.origin_country = s.origin_country,
                t.last_contact = s.last_contact,
                t.longitude = s.longitude,
                t.latitude = s.latitude,
                t.baro_altitude = s.baro_altitude,
                t.altitude_ft = s.altitude_ft,
                t.on_ground = s.on_ground,
                t.velocity = s.velocity,
                t.speed_knots = s.speed_knots,
                t.true_track = s.true_track,
                t.vertical_rate = s.vertical_rate,
                t.squawk = s.squawk,
                t.ingest_ts = s.ingest_ts,
                t.source_mode = s.source_mode
            WHEN NOT MATCHED THEN INSERT *
            """
        )

    return (
        raw_stream.writeStream.queryName("silver_ingestion")
        .foreachBatch(upsert_silver_batch)
        .option("checkpointLocation", f"{cfg.checkpoint_dir}/silver")
        .trigger(processingTime="10 seconds")
        .start()
    )


def main() -> None:
    cfg = get_settings()
    spark = create_spark_session("fts-silver-ingestion", cfg)
    spark.sparkContext.setLogLevel("WARN")
    ensure_namespaces_and_tables(spark)
    query = start_stream(spark, cfg)
    query.awaitTermination()


if __name__ == "__main__":
    main()
