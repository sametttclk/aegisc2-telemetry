"""Scenario orchestration and DLQ fault-injection engine for AegisC2 Telemetry Simulator."""

from __future__ import annotations

import json
import random
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterator

from simulator.config import TOPIC_RAW_ADSB, TOPIC_RAW_AIS, SimulatorConfig
from simulator.generators.adsb import AircraftTrack, default_air_fleet
from simulator.generators.ais import VesselTrack, default_maritime_fleet
from simulator.security.stanag import ClassificationLevel, StanagEnvelopeSigner


@dataclass(frozen=True, slots=True)
class OutboundRecord:
    topic: str
    key: str
    value: bytes
    fault_kind: str | None = None


class ScenarioEngine:
    """Produces continuous multi-domain telemetry + geofence/spoofing/DLQ fault records."""

    def __init__(self, config: SimulatorConfig, seed: int | None = None) -> None:
        self.config = config
        self._rng = random.Random(seed)
        self.signer = StanagEnvelopeSigner(
            key_id=config.stanag_hmac_key_id,
            hmac_secret=config.stanag_hmac_secret,
            originator_id=config.originator_id,
        )
        self.air_fleet: list[AircraftTrack] = default_air_fleet()
        self.maritime_fleet: list[VesselTrack] = default_maritime_fleet()
        self._tick = 0

    def _encode_envelope(self, envelope: dict) -> bytes:
        return json.dumps(envelope, separators=(",", ":"), ensure_ascii=False).encode("utf-8")

    def build_fault_record(self, fault_kind: str | None = None) -> OutboundRecord:
        """Generates intentional malformed/tampered records matching V_MODEL_TEST_PLAN TC-02 & TC-07."""
        kind = fault_kind or self._rng.choice(
            ["MALFORMED_NMEA", "SCHEMA_VIOLATION", "COORDINATE_OUT_OF_RANGE", "STANAG_SIGNATURE_INVALID"]
        )
        now = datetime.now(timezone.utc)

        if kind == "MALFORMED_NMEA":
            vessel = self.maritime_fleet[0]
            payload = vessel.to_payload(now)
            payload["rawNmea"] = "!AIVDM,1,1,,B,13u?etPv2;0n:dDPwUM1U1Cb069D,0*FF"
            env = self.signer.sign_envelope(payload, vessel.classification, vessel.releasable_to, now)
            return OutboundRecord(TOPIC_RAW_AIS, vessel.mmsi, self._encode_envelope(env), fault_kind=kind)

        if kind == "SCHEMA_VIOLATION":
            return OutboundRecord(
                TOPIC_RAW_ADSB,
                "DEAD00",
                b'{"payload": {"latitude": 99.5',
                fault_kind=kind,
            )

        if kind == "COORDINATE_OUT_OF_RANGE":
            aircraft = self.air_fleet[0]
            payload = aircraft.to_payload(now)
            payload["latitude"] = 124.0
            env = self.signer.sign_envelope(payload, aircraft.classification, aircraft.releasable_to, now)
            return OutboundRecord(TOPIC_RAW_ADSB, aircraft.icao24, self._encode_envelope(env), fault_kind=kind)

        # STANAG_SIGNATURE_INVALID: simulate classification downgrade attack (NATO_SECRET -> UNCLASSIFIED)
        secret_aircraft = self.air_fleet[-1]
        payload = secret_aircraft.to_payload(now)
        env = self.signer.sign_envelope(
            payload,
            ClassificationLevel.NATO_SECRET,
            ["NATO", "TUR"],
            now,
        )
        env["confidentialityLabel"]["classification"] = ClassificationLevel.UNCLASSIFIED.value
        return OutboundRecord(TOPIC_RAW_ADSB, secret_aircraft.icao24, self._encode_envelope(env), fault_kind=kind)

    def next_record(self, dt_seconds: float = 0.05) -> OutboundRecord:
        """Emits the next ADS-B, AIS, or fault-injected Kafka record."""
        self._tick += 1

        if self.config.fault_rate > 0.0 and self._rng.random() < self.config.fault_rate:
            return self.build_fault_record()

        now = datetime.now(timezone.utc)
        total_air = len(self.air_fleet)
        total_sea = len(self.maritime_fleet)
        idx = self._tick % (total_air + total_sea)

        if idx < total_air:
            track = self.air_fleet[idx]
            track.step(dt_seconds)
            payload = track.to_payload(now)
            env = self.signer.sign_envelope(payload, track.classification, track.releasable_to, now)
            return OutboundRecord(TOPIC_RAW_ADSB, track.icao24, self._encode_envelope(env))

        vessel = self.maritime_fleet[idx - total_air]
        vessel.step(dt_seconds)
        payload = vessel.to_payload(now)
        env = self.signer.sign_envelope(payload, vessel.classification, vessel.releasable_to, now)
        return OutboundRecord(TOPIC_RAW_AIS, vessel.mmsi, self._encode_envelope(env))

    def stream(self, count: int | None = None, dt_seconds: float = 0.05) -> Iterator[OutboundRecord]:
        emitted = 0
        while count is None or emitted < count:
            yield self.next_record(dt_seconds=dt_seconds)
            emitted += 1
