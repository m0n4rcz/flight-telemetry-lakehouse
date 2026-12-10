"""Deterministic Replay & Chaos Simulator for ADS-B flight telemetry."""

from __future__ import annotations

import csv
import math
import random
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_AIRPORTS_CSV = Path(__file__).resolve().parents[2] / "data" / "seed" / "airports.csv"
DEFAULT_AIRCRAFT_CSV = (
    Path(__file__).resolve().parents[2] / "data" / "seed" / "aircraft_metadata.csv"
)

ROUTE_PAIRS: list[tuple[str, str]] = [
    ("HAN", "SGN"),
    ("SGN", "DAD"),
    ("HAN", "DAD"),
    ("SGN", "SIN"),
    ("HAN", "BKK"),
    ("DAD", "ICN"),
    ("SGN", "KUL"),
    ("HAN", "HKG"),
    ("SIN", "BKK"),
    ("SGN", "PQC"),
]


@dataclass
class SimulatedFlight:
    """State of a simulated flight progressing along a great-circle-like segment."""

    icao24: str
    callsign: str
    origin_country: str
    origin_lat: float
    origin_lon: float
    dest_lat: float
    dest_lon: float
    progress: float
    step_delta: float
    cruise_altitude_m: float
    velocity_mps: float


@dataclass(frozen=True)
class SimulatedRecord:
    """Record emitted by simulator, optionally bypassing Producer validation."""

    payload: dict[str, Any]
    bypass_producer_validation: bool = False


def _bearing_degrees(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Compute initial compass bearing from (lat1, lon1) to (lat2, lon2)."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dlon = math.radians(lon2 - lon1)
    x = math.sin(dlon) * math.cos(phi2)
    y = math.cos(phi1) * math.sin(phi2) - math.sin(phi1) * math.cos(phi2) * math.cos(dlon)
    return (math.degrees(math.atan2(x, y)) + 360.0) % 360.0


def _load_airports(path: Path) -> dict[str, dict[str, Any]]:
    airports: dict[str, dict[str, Any]] = {}
    with path.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            airports[row["iata_code"]] = {
                "lat": float(row["latitude"]),
                "lon": float(row["longitude"]),
                "country": row["country"],
            }
    return airports


def _load_aircraft(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


class FlightSimulator:
    """Generates realistic ADS-B telemetry and optional chaos faults for testing/demos."""

    def __init__(
        self,
        inject_faults: bool = False,
        seed: int = 42,
        airports_csv: Path = DEFAULT_AIRPORTS_CSV,
        aircraft_csv: Path = DEFAULT_AIRCRAFT_CSV,
        base_epoch: int | None = None,
    ) -> None:
        self.inject_faults = inject_faults
        self.rng = random.Random(seed)
        self.airports = _load_airports(airports_csv)
        self.aircraft = _load_aircraft(aircraft_csv)
        self.batch_count = 0
        self.base_epoch = base_epoch
        self._recent_valid: list[dict[str, Any]] = []
        self.flights = self._init_flights()

    def _init_flights(self) -> list[SimulatedFlight]:
        flights: list[SimulatedFlight] = []
        for idx, ac in enumerate(self.aircraft[:12]):
            orig_code, dest_code = ROUTE_PAIRS[idx % len(ROUTE_PAIRS)]
            orig = self.airports[orig_code]
            dest = self.airports[dest_code]
            op_icao = ac["operator_icao"]
            flights.append(
                SimulatedFlight(
                    icao24=ac["icao24"].lower(),
                    callsign=f"{op_icao}{200 + idx}",
                    origin_country=orig["country"],
                    origin_lat=orig["lat"],
                    origin_lon=orig["lon"],
                    dest_lat=dest["lat"],
                    dest_lon=dest["lon"],
                    progress=round(0.05 + (idx % 5) * 0.15, 2),
                    step_delta=0.04,
                    cruise_altitude_m=9500.0 + (idx % 4) * 500.0,
                    velocity_mps=220.0 + (idx % 5) * 10.0,
                )
            )
        return flights

    def _current_epoch(self) -> int:
        if self.base_epoch is not None:
            return self.base_epoch + self.batch_count * 5
        return int(datetime.now(timezone.utc).timestamp())

    def next_batch(self) -> list[SimulatedRecord]:
        """Advance all simulated flights one step and optionally inject chaos faults."""
        self.batch_count += 1
        now_epoch = self._current_epoch()
        ingest_ts = datetime.fromtimestamp(now_epoch, tz=timezone.utc).isoformat()
        batch: list[SimulatedRecord] = []

        for idx, flight in enumerate(self.flights):
            flight.progress += flight.step_delta
            if flight.progress >= 1.0:
                flight.progress = 0.02

            lat = flight.origin_lat + (flight.dest_lat - flight.origin_lat) * flight.progress
            lon = flight.origin_lon + (flight.dest_lon - flight.origin_lon) * flight.progress
            track = _bearing_degrees(
                flight.origin_lat, flight.origin_lon, flight.dest_lat, flight.dest_lon
            )

            # Altitude profile: climb, cruise, descend
            if flight.progress < 0.15:
                alt = flight.cruise_altitude_m * (flight.progress / 0.15)
                v_rate = 10.5
            elif flight.progress > 0.85:
                alt = flight.cruise_altitude_m * ((1.0 - flight.progress) / 0.15)
                v_rate = -9.0
            else:
                alt = flight.cruise_altitude_m
                v_rate = 0.0

            squawk = "2000"
            if self.inject_faults:
                # Deterministic anomaly scenarios on specific batches for reproducible demos
                if self.batch_count % 4 == 0 and idx == 0:
                    squawk = "7700"
                if self.batch_count % 5 == 0 and idx == 1:
                    alt = 8500.0
                    v_rate = -18.5
                if idx == 2:
                    # Holding pattern: circle tightly around origin airport (+45 deg per batch)
                    track = float((self.batch_count * 45) % 360)
                    angle_rad = math.radians(track)
                    lat = flight.origin_lat + 0.08 * math.cos(angle_rad)
                    lon = flight.origin_lon + 0.08 * math.sin(angle_rad)
                    alt = 3200.0
                    v_rate = 0.0

            payload: dict[str, Any] = {
                "icao24": flight.icao24,
                "callsign": f" {flight.callsign} ",
                "origin_country": flight.origin_country,
                "time_position": now_epoch,
                "last_contact": now_epoch,
                "longitude": round(lon, 6),
                "latitude": round(lat, 6),
                "baro_altitude": round(alt, 2),
                "on_ground": False,
                "velocity": round(flight.velocity_mps, 2),
                "true_track": round(track, 2),
                "vertical_rate": round(v_rate, 2),
                "squawk": squawk,
                "ingest_ts": ingest_ts,
                "source_mode": "replay",
            }
            batch.append(SimulatedRecord(payload=payload, bypass_producer_validation=False))
            self._recent_valid.append(payload)
            if len(self._recent_valid) > 50:
                self._recent_valid.pop(0)

            if self.inject_faults:
                roll = self.rng.random()
                if roll < 0.03:
                    # ~3% malformed records: split between producer-caught & raw-bypass
                    if self.rng.random() < 0.5:
                        bad_payload = {
                            **payload,
                            "latitude": 145.0,  # Invalid latitude -> Producer DLQ
                        }
                        batch.append(
                            SimulatedRecord(payload=bad_payload, bypass_producer_validation=False)
                        )
                    else:
                        corrupt_upstream = {
                            **payload,
                            "icao24": "BAD_HEX",
                            "longitude": -250.0,  # Bypasses Producer -> Spark Bronze DLQ
                        }
                        batch.append(
                            SimulatedRecord(
                                payload=corrupt_upstream, bypass_producer_validation=True
                            )
                        )
                elif roll < 0.08 and self._recent_valid:
                    # ~5% duplicate and late-arriving records (2-5 minutes late)
                    sample = dict(self.rng.choice(self._recent_valid))
                    late_offset = self.rng.randint(120, 300)
                    sample["time_position"] = max(1, int(sample["time_position"]) - late_offset)
                    sample["ingest_ts"] = ingest_ts
                    batch.append(SimulatedRecord(payload=sample, bypass_producer_validation=False))

        return batch
