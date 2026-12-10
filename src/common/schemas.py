"""Pydantic v2 Data Contracts for ADS-B flight telemetry and DLQ events."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Literal

from pydantic import BaseModel, Field, field_validator

ICAO24_PATTERN = re.compile(r"^[0-9a-f]{6}$")


class FlightStateEvent(BaseModel):
    """Validated ADS-B flight state event emitted to flights.raw."""

    icao24: str = Field(..., description="Unique ICAO 24-bit transponder address (6-char hex)")
    callsign: str | None = Field(default=None, description="Flight callsign, whitespace trimmed")
    origin_country: str = Field(..., min_length=1)
    time_position: int = Field(..., gt=0, description="Unix timestamp (seconds) of last position")
    last_contact: int = Field(..., gt=0, description="Unix timestamp (seconds) of last contact")
    longitude: float = Field(..., ge=-180.0, le=180.0)
    latitude: float = Field(..., ge=-90.0, le=90.0)
    baro_altitude: float | None = Field(default=None, ge=-500.0, le=20000.0)
    on_ground: bool
    velocity: float | None = Field(default=None, ge=0.0, le=400.0)
    true_track: float | None = Field(default=None, ge=0.0, le=360.0)
    vertical_rate: float | None = Field(default=None, ge=-100.0, le=100.0)
    squawk: str | None = Field(default=None)
    ingest_ts: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    source_mode: Literal["live", "replay"] = "replay"

    @field_validator("icao24", mode="before")
    @classmethod
    def validate_icao24(cls, value: object) -> str:
        if not isinstance(value, str):
            raise ValueError("icao24 must be a string")
        cleaned = value.strip().lower()
        if not ICAO24_PATTERN.match(cleaned):
            raise ValueError(f"icao24 '{value}' must be 6 hexadecimal characters")
        return cleaned

    @field_validator("callsign", mode="before")
    @classmethod
    def normalize_callsign(cls, value: object) -> str | None:
        if value is None:
            return None
        cleaned = str(value).strip().upper()
        return cleaned or None

    @field_validator("squawk", mode="before")
    @classmethod
    def normalize_squawk(cls, value: object) -> str | None:
        if value is None:
            return None
        cleaned = str(value).strip()
        return cleaned or None


class DLQEvent(BaseModel):
    """Dead Letter Queue envelope capturing rejected records and error context."""

    raw_payload: str
    error_reason: str
    failed_stage: Literal["producer", "spark_bronze"]
    failed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    source_mode: str = "unknown"
