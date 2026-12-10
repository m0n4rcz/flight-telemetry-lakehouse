"""Redpanda/Kafka producer supporting live OpenSky and replay/chaos modes with DLQ routing."""

from __future__ import annotations

import argparse
import json
import logging
import time
from typing import Any

from kafka import KafkaProducer
from pydantic import ValidationError

from src.common.config import Settings, get_settings
from src.common.schemas import DLQEvent, FlightStateEvent
from src.ingestion.opensky_client import OpenSkyClient
from src.ingestion.simulator import FlightSimulator, SimulatedRecord

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)


def _build_kafka_producer(bootstrap_servers: str) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=3,
    )


def validate_and_route(
    raw_record: dict[str, Any],
    bypass_producer_validation: bool = False,
) -> tuple[str, str | None, dict[str, Any]]:
    """Validate record via FlightStateEvent and return (target_stream, key, payload)."""
    if bypass_producer_validation:
        return "raw", str(raw_record.get("icao24") or "unknown"), raw_record

    try:
        event = FlightStateEvent.model_validate(raw_record)
        return "raw", event.icao24, event.model_dump(mode="json")
    except ValidationError as exc:
        dlq = DLQEvent(
            raw_payload=json.dumps(raw_record, default=str),
            error_reason=str(exc),
            failed_stage="producer",
            source_mode=str(raw_record.get("source_mode", "unknown")),
        )
        return "dlq", str(raw_record.get("icao24") or "unknown"), dlq.model_dump(mode="json")


def run_producer(
    mode: str,
    inject_faults: bool,
    interval: int,
    max_batches: int,
    dry_run: bool,
    settings: Settings | None = None,
) -> None:
    """Run ingestion loop in live or replay mode."""
    cfg = settings or get_settings()
    producer = None if dry_run else _build_kafka_producer(cfg.redpanda_bootstrap_servers)

    simulator = FlightSimulator(inject_faults=inject_faults) if mode == "replay" else None
    client = (
        OpenSkyClient(
            lamin=cfg.opensky_lamin,
            lomin=cfg.opensky_lomin,
            lamax=cfg.opensky_lamax,
            lomax=cfg.opensky_lomax,
            username=cfg.opensky_username,
            password=cfg.opensky_password,
        )
        if mode == "live"
        else None
    )

    batch_num = 0
    try:
        while max_batches <= 0 or batch_num < max_batches:
            batch_num += 1
            if mode == "replay":
                assert simulator is not None
                records = simulator.next_batch()
            else:
                assert client is not None
                raw_states = client.fetch_raw_states()
                records = [SimulatedRecord(payload=item) for item in raw_states]

            raw_count = 0
            dlq_count = 0
            for item in records:
                stream_type, key, out_payload = validate_and_route(
                    item.payload, bypass_producer_validation=item.bypass_producer_validation
                )
                topic = cfg.topic_raw if stream_type == "raw" else cfg.topic_dlq
                if stream_type == "raw":
                    raw_count += 1
                else:
                    dlq_count += 1

                if producer is not None:
                    producer.send(topic, key=key, value=out_payload)

            if producer is not None:
                producer.flush()
            logger.info(
                "Batch %d (%s): sent %d -> %s, %d -> %s%s",
                batch_num,
                mode,
                raw_count,
                cfg.topic_raw,
                dlq_count,
                cfg.topic_dlq,
                " [DRY-RUN]" if dry_run else "",
            )

            if max_batches > 0 and batch_num >= max_batches:
                break
            time.sleep(interval)
    finally:
        if producer is not None:
            producer.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Flight Tracking Telemetry Producer")
    parser.add_argument("--mode", choices=["live", "replay"], default="replay")
    parser.add_argument("--inject-faults", action="store_true")
    parser.add_argument("--interval", type=int, default=5)
    parser.add_argument("--max-batches", type=int, default=0, help="0 means run continuously")
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    run_producer(
        mode=args.mode,
        inject_faults=args.inject_faults,
        interval=args.interval,
        max_batches=args.max_batches,
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    main()
