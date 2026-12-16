"""Airborne ADS-B trajectory generator with spherical kinematics."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from simulator.security.stanag import ClassificationLevel

EARTH_RADIUS_NM = 3440.065


@dataclass(slots=True)
class AircraftTrack:
    icao24: str
    callsign: str
    latitude: float
    longitude: float
    altitude_meters: float
    speed_knots: float
    heading_degrees: float
    classification: ClassificationLevel
    releasable_to: list[str]
    turn_rate_deg_per_sec: float = 0.0

    @property
    def track_id(self) -> str:
        return f"ADSB:{self.icao24}"

    def step(self, dt_seconds: float) -> None:
        """Advance aircraft position along Great Circle heading."""
        self.heading_degrees = (self.heading_degrees + self.turn_rate_deg_per_sec * dt_seconds) % 360.0
        distance_nm = (self.speed_knots / 3600.0) * dt_seconds
        angular_dist = distance_nm / EARTH_RADIUS_NM

        lat1 = math.radians(self.latitude)
        lon1 = math.radians(self.longitude)
        brng = math.radians(self.heading_degrees)

        lat2 = math.asin(
            math.sin(lat1) * math.cos(angular_dist)
            + math.cos(lat1) * math.sin(angular_dist) * math.cos(brng)
        )
        lon2 = lon1 + math.atan2(
            math.sin(brng) * math.sin(angular_dist) * math.cos(lat1),
            math.cos(angular_dist) - math.sin(lat1) * math.sin(lat2),
        )

        self.latitude = max(-89.9, min(89.9, math.degrees(lat2)))
        self.longitude = ((math.degrees(lon2) + 180.0) % 360.0) - 180.0

        # Keep simulated fleet within Aegean theater box (24.0..30.0 E, 36.0..41.0 N)
        if self.latitude < 36.2 or self.latitude > 40.8:
            self.heading_degrees = (180.0 - self.heading_degrees) % 360.0
        if self.longitude < 24.2 or self.longitude > 29.8:
            self.heading_degrees = (360.0 - self.heading_degrees) % 360.0

    def to_payload(self, event_time: datetime | None = None) -> dict[str, Any]:
        ts = (event_time or datetime.now(timezone.utc)).astimezone(timezone.utc)
        return {
            "trackId": self.track_id,
            "domain": "AIR",
            "platformIdentifier": self.icao24,
            "callsign": self.callsign,
            "latitude": round(self.latitude, 6),
            "longitude": round(self.longitude, 6),
            "altitudeMeters": round(self.altitude_meters, 2),
            "speedKnots": round(self.speed_knots, 2),
            "headingDegrees": round(self.heading_degrees % 360.0, 2),
            "eventTime": ts.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "rawNmea": None,
        }


def default_air_fleet() -> list[AircraftTrack]:
    """Canonical multi-classification airborne fleet aligned with ARCHITECTURE.md & V_MODEL_TEST_PLAN.md."""
    return [
        AircraftTrack(
            icao24="4BA110",
            callsign="THY421",
            latitude=38.4237,
            longitude=27.1428,
            altitude_meters=8534.4,
            speed_knots=430.5,
            heading_degrees=265.0,
            classification=ClassificationLevel.UNCLASSIFIED,
            releasable_to=["PUBLIC"],
        ),
        AircraftTrack(
            icao24="4BA204",
            callsign="PGT812",
            latitude=37.9210,
            longitude=27.5100,
            altitude_meters=9450.0,
            speed_knots=412.0,
            heading_degrees=315.0,
            classification=ClassificationLevel.UNCLASSIFIED,
            releasable_to=["PUBLIC"],
        ),
        AircraftTrack(
            icao24="4BA610",
            callsign="PATROL02",
            latitude=38.8500,
            longitude=26.4200,
            altitude_meters=4200.0,
            speed_knots=265.0,
            heading_degrees=180.0,
            classification=ClassificationLevel.NATO_CONFIDENTIAL,
            releasable_to=["NATO", "TUR"],
            turn_rate_deg_per_sec=0.4,
        ),
        AircraftTrack(
            icao24="4BA9C2",
            callsign="TUAF104",
            latitude=39.3500,
            longitude=25.9000,
            altitude_meters=9144.0,
            speed_knots=445.2,
            heading_degrees=268.5,
            classification=ClassificationLevel.NATO_SECRET,
            releasable_to=["NATO", "TUR"],
            turn_rate_deg_per_sec=0.2,
        ),
    ]
