"""Maritime AIS NMEA 0183 (!AIVDM) + JSON trajectory generator."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from simulator.security.stanag import ClassificationLevel

EARTH_RADIUS_NM = 3440.065


def nmea_checksum(body: str) -> str:
    """Computes standard 8-bit XOR NMEA 0183 checksum (two uppercase hex chars)."""
    checksum = 0
    for ch in body:
        checksum ^= ord(ch)
    return f"{checksum:02X}"


def verify_nmea_checksum(sentence: str) -> bool:
    """Validates a complete NMEA 0183 sentence such as '!AIVDM,...*HH'."""
    if not sentence or sentence[0] not in ("!", "$") or "*" not in sentence:
        return False
    body_and_prefix, provided = sentence.rsplit("*", 1)
    if len(provided) != 2:
        return False
    expected = nmea_checksum(body_and_prefix[1:])
    return expected.upper() == provided.upper()


def _encode_ais_sixbit(bitstring: str) -> tuple[str, int]:
    """Encodes a binary string into AIS 6-bit armored ASCII payload."""
    fill_bits = (6 - (len(bitstring) % 6)) % 6
    padded = bitstring + ("0" * fill_bits)
    chars: list[str] = []
    for i in range(0, len(padded), 6):
        val = int(padded[i : i + 6], 2)
        val += 48
        if val > 87:
            val += 8
        chars.append(chr(val))
    return "".join(chars), fill_bits


def _signed_bits(value: int, width: int) -> str:
    mask = (1 << width) - 1
    return format(value & mask, f"0{width}b")


def encode_aivdm_type1(
    mmsi: str,
    latitude: float,
    longitude: float,
    speed_knots: float,
    heading_degrees: float,
    channel: str = "A",
) -> str:
    """Encodes an ITU-R M.1371 AIS Position Report Class A (Type 1) NMEA !AIVDM sentence."""
    mmsi_int = int(mmsi)
    sog = min(1022, max(0, int(round(speed_knots * 10.0))))
    lon_10000 = int(round(longitude * 600000.0))
    lat_10000 = int(round(latitude * 600000.0))
    cog = int(round((heading_degrees % 360.0) * 10.0)) % 3600
    hdg = int(round(heading_degrees)) % 360

    bits = (
        f"{1:06b}"                      # Message Type 1
        f"{0:02b}"                      # Repeat indicator
        f"{mmsi_int:030b}"              # MMSI (30 bits)
        f"{0:04b}"                      # Nav status: Under way using engine
        f"{0:08b}"                      # Rate of turn
        f"{sog:010b}"                   # Speed over ground (1/10 kt)
        f"1"                            # Position accuracy (high)
        f"{_signed_bits(lon_10000, 28)}"
        f"{_signed_bits(lat_10000, 27)}"
        f"{cog:012b}"                   # Course over ground
        f"{hdg:09b}"                    # True heading
        f"{0:06b}"                      # Timestamp second
        f"{0:02b}"                      # Maneuver indicator
        f"{0:03b}"                      # Spare
        f"0"                            # RAIM flag
        f"{0:019b}"                     # Radio status
    )
    armored, fill_bits = _encode_ais_sixbit(bits)
    body = f"AIVDM,1,1,,{channel},{armored},{fill_bits}"
    return f"!{body}*{nmea_checksum(body)}"


@dataclass(slots=True)
class VesselTrack:
    mmsi: str
    callsign: str
    latitude: float
    longitude: float
    speed_knots: float
    heading_degrees: float
    classification: ClassificationLevel
    releasable_to: list[str]
    incursion_target: tuple[float, float] | None = None

    @property
    def track_id(self) -> str:
        return f"AIS:{self.mmsi}"

    def step(self, dt_seconds: float) -> None:
        if self.incursion_target is not None:
            t_lat, t_lon = self.incursion_target
            dlat = t_lat - self.latitude
            dlon = (t_lon - self.longitude) * math.cos(math.radians(self.latitude))
            if abs(dlat) > 0.005 or abs(dlon) > 0.005:
                self.heading_degrees = (math.degrees(math.atan2(dlon, dlat))) % 360.0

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

        if self.incursion_target is None:
            if self.latitude < 36.5 or self.latitude > 40.3:
                self.heading_degrees = (180.0 - self.heading_degrees) % 360.0
            if self.longitude < 24.5 or self.longitude > 27.1:
                self.heading_degrees = (360.0 - self.heading_degrees) % 360.0

    def to_payload(self, event_time: datetime | None = None) -> dict[str, Any]:
        ts = (event_time or datetime.now(timezone.utc)).astimezone(timezone.utc)
        raw_nmea = encode_aivdm_type1(
            mmsi=self.mmsi,
            latitude=self.latitude,
            longitude=self.longitude,
            speed_knots=self.speed_knots,
            heading_degrees=self.heading_degrees,
        )
        return {
            "trackId": self.track_id,
            "domain": "MARITIME",
            "platformIdentifier": self.mmsi,
            "callsign": self.callsign,
            "latitude": round(self.latitude, 6),
            "longitude": round(self.longitude, 6),
            "altitudeMeters": 0.0,
            "speedKnots": round(self.speed_knots, 2),
            "headingDegrees": round(self.heading_degrees % 360.0, 2),
            "eventTime": ts.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "rawNmea": raw_nmea,
        }


def default_maritime_fleet() -> list[VesselTrack]:
    """Canonical maritime fleet including MEZ-AEGEAN-04 incursion vessel AIS:271044812."""
    return [
        VesselTrack(
            mmsi="271000101",
            callsign="MV_AEGEAN_STAR",
            latitude=37.6500,
            longitude=26.1500,
            speed_knots=14.0,
            heading_degrees=15.0,
            classification=ClassificationLevel.UNCLASSIFIED,
            releasable_to=["PUBLIC"],
        ),
        VesselTrack(
            mmsi="271044812",
            callsign="MV_KRONOS_7",
            latitude=38.2200,
            longitude=26.5200,
            speed_knots=22.5,
            heading_degrees=42.0,
            classification=ClassificationLevel.NATO_CONFIDENTIAL,
            releasable_to=["NATO", "TUR"],
            # Drives straight into seeded MEZ-AEGEAN-04 (lon 26.60..27.05, lat 38.30..38.70)
            incursion_target=(38.5102, 26.8214),
        ),
        VesselTrack(
            mmsi="271900401",
            callsign="TCG_BARBAROS",
            latitude=38.9500,
            longitude=26.0500,
            speed_knots=19.0,
            heading_degrees=210.0,
            classification=ClassificationLevel.NATO_SECRET,
            releasable_to=["NATO", "TUR"],
        ),
    ]
