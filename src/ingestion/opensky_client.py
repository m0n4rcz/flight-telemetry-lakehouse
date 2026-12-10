"""OpenSky Network REST API client with retry and rate-limit handling."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

import requests
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

logger = logging.getLogger(__name__)

OPENSKY_STATES_URL = "https://opensky-network.org/api/states/all"


class OpenSkyRateLimitError(RuntimeError):
    """Raised when OpenSky API returns HTTP 429 or transient 5xx."""


class OpenSkyClient:
    """Fetches live ADS-B state vectors within a configured geographic bounding box."""

    def __init__(
        self,
        lamin: float,
        lomin: float,
        lamax: float,
        lomax: float,
        username: str | None = None,
        password: str | None = None,
        timeout_seconds: int = 15,
    ) -> None:
        self.lamin = lamin
        self.lomin = lomin
        self.lamax = lamax
        self.lomax = lomax
        self.auth = (username, password) if username and password else None
        self.timeout_seconds = timeout_seconds

    @retry(
        retry=retry_if_exception_type((OpenSkyRateLimitError, requests.RequestException)),
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=2, min=2, max=30),
        reraise=True,
    )
    def fetch_raw_states(self) -> list[dict[str, Any]]:
        """Query OpenSky API and map raw state arrays into telemetry dicts."""
        params = {
            "lamin": self.lamin,
            "lomin": self.lomin,
            "lamax": self.lamax,
            "lomax": self.lomax,
        }
        response = requests.get(
            OPENSKY_STATES_URL,
            params=params,
            auth=self.auth,
            timeout=self.timeout_seconds,
        )
        if response.status_code == 429 or response.status_code >= 500:
            logger.warning("OpenSky transient error status=%s", response.status_code)
            raise OpenSkyRateLimitError(f"OpenSky HTTP {response.status_code}")
        response.raise_for_status()

        payload = response.json()
        states = payload.get("states") or []
        ingest_ts = datetime.now(timezone.utc).isoformat()
        records: list[dict[str, Any]] = []

        for state in states:
            # Skip airborne records missing core positional coordinates
            if len(state) < 15 or state[5] is None or state[6] is None:
                continue
            time_pos = state[3] if state[3] is not None else state[4]
            if time_pos is None:
                continue
            records.append(
                {
                    "icao24": state[0],
                    "callsign": state[1],
                    "origin_country": state[2] or "Unknown",
                    "time_position": int(time_pos),
                    "last_contact": int(state[4] or time_pos),
                    "longitude": float(state[5]),
                    "latitude": float(state[6]),
                    "baro_altitude": float(state[7]) if state[7] is not None else None,
                    "on_ground": bool(state[8]),
                    "velocity": float(state[9]) if state[9] is not None else None,
                    "true_track": float(state[10]) if state[10] is not None else None,
                    "vertical_rate": float(state[11]) if state[11] is not None else None,
                    "squawk": state[14],
                    "ingest_ts": ingest_ts,
                    "source_mode": "live",
                }
            )
        return records
