"""Single-JVM runner starting all 5 decoupled Spark Structured Streaming queries."""

from __future__ import annotations

from src.common.config import get_settings
from src.streaming import (
    anomaly_detector,
    bronze_ingestion,
    dlq_sink,
    holding_pattern_detector,
    silver_ingestion,
)
from src.streaming.spark_session import create_spark_session, ensure_namespaces_and_tables


def main() -> None:
    cfg = get_settings()
    spark = create_spark_session("fts-streaming-platform", cfg)
    spark.sparkContext.setLogLevel("WARN")
    ensure_namespaces_and_tables(spark)

    queries = [
        bronze_ingestion.start_stream(spark, cfg),
        dlq_sink.start_stream(spark, cfg),
        silver_ingestion.start_stream(spark, cfg),
        anomaly_detector.start_stream(spark, cfg),
        holding_pattern_detector.start_stream(spark, cfg),
    ]
    for q in queries:
        print(f"Started streaming query: name={q.name}, id={q.id}")

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
