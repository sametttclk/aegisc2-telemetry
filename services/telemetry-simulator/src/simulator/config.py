"""Runtime configuration for AegisC2 Telemetry Simulator."""

from __future__ import annotations

import os
from dataclasses import dataclass

TOPIC_RAW_ADSB = "telemetry.raw.adsb"
TOPIC_RAW_AIS = "telemetry.raw.ais"


@dataclass(frozen=True, slots=True)
class SimulatorConfig:
    kafka_bootstrap_servers: str = "localhost:29092"
    stanag_hmac_key_id: str = "aegis-hmac-key-2026-v1"
    stanag_hmac_secret: str = "aegisc2-dev-stanag4778-hmac-signing-key-2026-change-in-prod"
    events_per_sec: int = 1000
    fault_rate: float = 0.02
    scenario: str = "aegean_mixed"
    originator_id: str = "SENSOR-RADAR-AEGEAN-01"

    @classmethod
    def from_env(cls) -> SimulatorConfig:
        defaults = cls()
        return cls(
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", defaults.kafka_bootstrap_servers),
            stanag_hmac_key_id=os.getenv("STANAG_HMAC_KEY_ID", defaults.stanag_hmac_key_id),
            stanag_hmac_secret=os.getenv("STANAG_HMAC_SECRET", defaults.stanag_hmac_secret),
            events_per_sec=int(os.getenv("SIMULATOR_EVENTS_PER_SEC", str(defaults.events_per_sec))),
            fault_rate=float(os.getenv("SIMULATOR_FAULT_RATE", str(defaults.fault_rate))),
            scenario=os.getenv("SIMULATOR_SCENARIO", defaults.scenario),
            originator_id=os.getenv("SIMULATOR_ORIGINATOR_ID", defaults.originator_id),
        )
