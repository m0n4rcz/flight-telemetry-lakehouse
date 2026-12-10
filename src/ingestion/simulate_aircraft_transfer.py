"""Helper CLI toggling aircraft operator/owner in seed CSV to demonstrate dbt SCD Type 2."""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

DEFAULT_AIRCRAFT_CSV = (
    Path(__file__).resolve().parents[2] / "data" / "seed" / "aircraft_metadata.csv"
)

TRANSFER_PAIRS = {
    "888101": (
        ("Vietnam Airlines", "HVN", "Vietnam Airlines JSC"),
        ("Bamboo Airways", "BAV", "Bamboo Airways JSC"),
    ),
    "888103": (
        ("VietJet Air", "VJC", "VietJet Aviation JSC"),
        ("Pacific Airlines", "PIC", "Pacific Airlines JSC"),
    ),
}


def simulate_transfer(csv_path: Path = DEFAULT_AIRCRAFT_CSV) -> list[str]:
    """Toggle operator/owner for sample aircraft and persist updated CSV."""
    with csv_path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        fieldnames = list(reader.fieldnames or [])
        rows = list(reader)

    updated: list[str] = []
    for row in rows:
        icao = row["icao24"].strip().lower()
        if icao in TRANSFER_PAIRS:
            opt_a, opt_b = TRANSFER_PAIRS[icao]
            target = opt_b if row["operator"] == opt_a[0] else opt_a
            old_op = row["operator"]
            row["operator"], row["operator_icao"], row["owner"] = target
            updated.append(f"{icao} ({row['registration']}): {old_op} -> {row['operator']}")

    with csv_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    return updated


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulate aircraft operator transfer for SCD2.")
    parser.add_argument("--csv-path", type=Path, default=DEFAULT_AIRCRAFT_CSV)
    args = parser.parse_args()
    changes = simulate_transfer(args.csv_path)
    for line in changes:
        print(f"Transferred: {line}")


if __name__ == "__main__":
    main()
