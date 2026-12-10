"""Unit tests for Pydantic Data Contracts and Producer DLQ routing."""

from __future__ import annotations

import json

import pytest
from pydantic import ValidationError

from src.common.schemas import DLQEvent, FlightStateEvent
from src.ingestion.producer import validate_and_route


def _valid_payload() -> dict:
    return {
        "icao24": "888101",
        "callsign": " hvn201 ",
        "origin_country": "Vietnam",
        "time_position": 1733850000,
        "last_contact": 1733850005,
        "longitude": 105.8072,
        "latitude": 21.2212,
        "baro_altitude": 9500.0,
        "on_ground": False,
        "velocity": 230.5,
        "true_track": 175.0,
        "vertical_rate": 0.0,
        "squawk": " 2000 ",
        "source_mode": "replay",
    }


def test_valid_flight_state_normalizes_fields() -> None:
    event = FlightStateEvent.model_validate(_valid_payload())
    assert event.icao24 == "888101"
    assert event.callsign == "HVN201"
    assert event.squawk == "2000"


@pytest.mark.parametrize(
    "field,bad_value",
    [
        ("icao24", "INVALID"),
        ("icao24", "12345"),
        ("latitude", 95.0),
        ("latitude", -91.0),
        ("longitude", 181.0),
        ("velocity", -5.0),
        ("baro_altitude", 25000.0),
    ],
)
def test_invalid_flight_state_raises_validation_error(field: str, bad_value: object) -> None:
    payload = _valid_payload()
    payload[field] = bad_value
    with pytest.raises(ValidationError):
        FlightStateEvent.model_validate(payload)


def test_validate_and_route_sends_invalid_to_dlq() -> None:
    payload = _valid_payload()
    payload["latitude"] = 145.0
    target, key, out = validate_and_route(payload)
    assert target == "dlq"
    assert key == "888101"
    dlq = DLQEvent.model_validate(out)
    assert dlq.failed_stage == "producer"
    assert "latitude" in dlq.error_reason
    assert json.loads(dlq.raw_payload)["latitude"] == 145.0


def test_validate_and_route_allows_raw_bypass_for_spark_defense_test() -> None:
    payload = _valid_payload()
    payload["icao24"] = "BAD_HEX"
    target, key, out = validate_and_route(payload, bypass_producer_validation=True)
    assert target == "raw"
    assert key == "BAD_HEX"
    assert out["icao24"] == "BAD_HEX"
