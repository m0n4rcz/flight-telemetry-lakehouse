"""Batch Spark job loading static seed reference CSVs into Iceberg Bronze."""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType

from src.common.config import get_settings
from src.streaming.spark_session import create_spark_session, ensure_namespaces_and_tables

DEFAULT_SEED_DIR = Path(os.getenv("SEED_DATA_DIR", "/app/data/seed"))


def main() -> None:
    cfg = get_settings()
    spark = create_spark_session("fts-reference-loader", cfg)
    spark.sparkContext.setLogLevel("WARN")
    ensure_namespaces_and_tables(spark)

    airports_path = str(DEFAULT_SEED_DIR / "airports.csv")
    aircraft_path = str(DEFAULT_SEED_DIR / "aircraft_metadata.csv")

    airports_df = (
        spark.read.option("header", "true")
        .csv(airports_path)
        .withColumn("latitude", F.col("latitude").cast(DoubleType()))
        .withColumn("longitude", F.col("longitude").cast(DoubleType()))
        .withColumn("loaded_at", F.current_timestamp())
    )
    airports_df.writeTo("iceberg.bronze.ref_airports").createOrReplace()

    aircraft_df = (
        spark.read.option("header", "true")
        .csv(aircraft_path)
        .withColumn("icao24", F.lower(F.trim(F.col("icao24"))))
        .withColumn("built_year", F.col("built_year").cast(IntegerType()))
        .withColumn("loaded_at", F.current_timestamp())
    )
    aircraft_df.writeTo("iceberg.bronze.ref_aircraft").createOrReplace()

    print(
        f"Loaded {airports_df.count()} airports and {aircraft_df.count()} aircraft "
        "into Iceberg Bronze."
    )
    spark.stop()


if __name__ == "__main__":
    main()
