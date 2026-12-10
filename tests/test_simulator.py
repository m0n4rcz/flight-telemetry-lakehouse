"""Unit tests for deterministic Replay & Chaos Simulator."""

from __future__ import annotations

from src.ingestion.simulator import FlightSimulator


def test_simulator_is_deterministic_with_fixed_seed() -> None:
    sim_a = FlightSimulator(inject_faults=True, seed=42, base_epoch=1733850000)
    sim_b = FlightSimulator(inject_faults=True, seed=42, base_epoch=1733850000)

    batches_a = [sim_a.next_batch() for _ in range(10)]
    batches_b = [sim_b.next_batch() for _ in range(10)]
    assert batches_a == batches_b


def test_simulator_chaos_injects_squawk_descent_and_faults() -> None:
    sim = FlightSimulator(inject_faults=True, seed=42, base_epoch=1733850000)
    records = []
    for _ in range(25):
        records.extend(sim.next_batch())

    squawk_7700 = [r for r in records if r.payload.get("squawk") == "7700"]
    rapid_descent = [
        r
        for r in records
        if (r.payload.get("vertical_rate") or 0) < -15.0
        and (r.payload.get("baro_altitude") or 0) > 3000.0
    ]
    raw_bypass = [r for r in records if r.bypass_producer_validation]
    invalid_lat = [r for r in records if r.payload.get("latitude", 0) > 90.0]

    assert len(squawk_7700) >= 1
    assert len(rapid_descent) >= 1
    assert len(raw_bypass) >= 1
    assert len(invalid_lat) >= 1


def test_simulator_chaos_generates_holding_pattern_quadrants() -> None:
    sim = FlightSimulator(inject_faults=True, seed=42, base_epoch=1733850000)
    holding_icao = sim.flights[2].icao24
    tracks: list[float] = []
    lats: list[float] = []
    lons: list[float] = []

    for _ in range(10):
        for rec in sim.next_batch():
            if not rec.bypass_producer_validation and rec.payload.get("icao24") == holding_icao:
                tracks.append(float(rec.payload["true_track"]))
                lats.append(float(rec.payload["latitude"]))
                lons.append(float(rec.payload["longitude"]))

    quadrants = {int(t // 90) % 4 for t in tracks}
    assert quadrants == {0, 1, 2, 3}
    assert (max(lats) - min(lats)) < 0.35
    assert (max(lons) - min(lons)) < 0.35
