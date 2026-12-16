"""Unit, contract, and throughput verification tests for AegisC2 Telemetry Simulator."""

from __future__ import annotations

import json
import xml.etree.ElementTree as ET
from pathlib import Path

from simulator.config import TOPIC_RAW_ADSB, TOPIC_RAW_AIS, SimulatorConfig
from simulator.generators.ais import encode_aivdm_type1, verify_nmea_checksum
from simulator.producer import run_benchmark
from simulator.scenarios.engine import ScenarioEngine
from simulator.security.stanag import (
    ClassificationLevel,
    StanagEnvelopeSigner,
    label_to_stanag4774_xml,
)


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def test_stanag4778_sign_and_verify_roundtrip() -> None:
    signer = StanagEnvelopeSigner(key_id="aegis-hmac-key-2026-v1", hmac_secret="test-secret-key")
    payload = {
        "trackId": "ADSB:4BA9C2",
        "domain": "AIR",
        "platformIdentifier": "4BA9C2",
        "callsign": "TUAF104",
        "latitude": 38.4237,
        "longitude": 27.1428,
        "altitudeMeters": 9144.0,
        "speedKnots": 445.2,
        "headingDegrees": 268.5,
        "eventTime": "2026-12-03T08:15:30.100Z",
        "rawNmea": None,
    }
    envelope = signer.sign_envelope(payload, ClassificationLevel.NATO_SECRET, ["NATO", "TUR"])

    assert signer.verify_envelope(envelope) is True
    assert envelope["bindingInformation"]["standard"] == "STANAG-4778"
    assert envelope["confidentialityLabel"]["standard"] == "STANAG-4774"
    assert envelope["confidentialityLabel"]["classification"] == "NATO_SECRET"


def test_stanag4778_detects_classification_downgrade_and_payload_tamper() -> None:
    signer = StanagEnvelopeSigner(key_id="aegis-hmac-key-2026-v1", hmac_secret="test-secret-key")
    payload = {
        "trackId": "ADSB:4BA9C2",
        "domain": "AIR",
        "platformIdentifier": "4BA9C2",
        "callsign": "TUAF104",
        "latitude": 38.4237,
        "longitude": 27.1428,
        "altitudeMeters": 9144.0,
        "speedKnots": 445.2,
        "headingDegrees": 268.5,
        "eventTime": "2026-12-03T08:15:30.100Z",
        "rawNmea": None,
    }
    envelope = signer.sign_envelope(payload, ClassificationLevel.NATO_SECRET, ["NATO", "TUR"])

    # Classification downgrade attack (TC-02)
    downgraded = json.loads(json.dumps(envelope))
    downgraded["confidentialityLabel"]["classification"] = "UNCLASSIFIED"
    assert signer.verify_envelope(downgraded) is False

    # Payload coordinate tamper (TC-02)
    tampered = json.loads(json.dumps(envelope))
    tampered["payload"]["latitude"] = 38.4337
    assert signer.verify_envelope(tampered) is False


def test_stanag4774_xml_export_structure() -> None:
    signer = StanagEnvelopeSigner(key_id="aegis-hmac-key-2026-v1", hmac_secret="test-secret-key")
    label = signer.build_label(ClassificationLevel.NATO_CONFIDENTIAL, ["NATO", "TUR"])
    xml_text = label_to_stanag4774_xml(label)
    root = ET.fromstring(xml_text)

    ns = {"s4774": "urn:nato:stanag:4774:confidentialitymetadatalabel:1:0"}
    classification_el = root.find(".//s4774:Classification", ns)
    assert classification_el is not None
    assert classification_el.text == "NATO_CONFIDENTIAL"


def test_ais_aivdm_sentence_has_valid_nmea_checksum() -> None:
    sentence = encode_aivdm_type1(
        mmsi="271044812",
        latitude=38.5102,
        longitude=26.8214,
        speed_knots=22.5,
        heading_degrees=42.0,
    )
    assert sentence.startswith("!AIVDM,1,1,,A,")
    assert verify_nmea_checksum(sentence) is True
    assert verify_nmea_checksum(sentence[:-2] + "FF") is False


def test_scenario_engine_emits_valid_partition_keys_and_topics() -> None:
    cfg = SimulatorConfig(fault_rate=0.0)
    engine = ScenarioEngine(cfg, seed=123)
    records = list(engine.stream(count=20))

    adsb_records = [r for r in records if r.topic == TOPIC_RAW_ADSB]
    ais_records = [r for r in records if r.topic == TOPIC_RAW_AIS]
    assert len(adsb_records) > 0
    assert len(ais_records) > 0

    for rec in adsb_records:
        env = json.loads(rec.value.decode("utf-8"))
        assert len(rec.key) == 6  # ICAO24 6-char hex
        assert env["payload"]["trackId"] == f"ADSB:{rec.key}"
        assert engine.signer.verify_envelope(env) is True

    for rec in ais_records:
        env = json.loads(rec.value.decode("utf-8"))
        assert len(rec.key) == 9 and rec.key.isdigit()  # MMSI 9-digit
        assert env["payload"]["trackId"] == f"AIS:{rec.key}"
        assert verify_nmea_checksum(env["payload"]["rawNmea"]) is True
        assert engine.signer.verify_envelope(env) is True


def test_fault_injection_covers_all_dlq_reasons() -> None:
    cfg = SimulatorConfig(fault_rate=0.0)
    engine = ScenarioEngine(cfg, seed=7)

    bad_nmea = engine.build_fault_record("MALFORMED_NMEA")
    assert verify_nmea_checksum(json.loads(bad_nmea.value)["payload"]["rawNmea"]) is False

    bad_json = engine.build_fault_record("SCHEMA_VIOLATION")
    try:
        json.loads(bad_json.value)
        assert False, "Expected invalid JSON"
    except json.JSONDecodeError:
        pass

    bad_coords = engine.build_fault_record("COORDINATE_OUT_OF_RANGE")
    assert json.loads(bad_coords.value)["payload"]["latitude"] > 90.0

    bad_sig = engine.build_fault_record("STANAG_SIGNATURE_INVALID")
    assert engine.signer.verify_envelope(json.loads(bad_sig.value)) is False


def test_maritime_incursion_vessel_enters_mez_aegean_04() -> None:
    cfg = SimulatorConfig(fault_rate=0.0)
    engine = ScenarioEngine(cfg, seed=1)
    vessel = next(v for v in engine.maritime_fleet if v.mmsi == "271044812")

    # Simulate 2 hours of movement toward MEZ-AEGEAN-04 (lon 26.60..27.05, lat 38.30..38.70)
    entered = False
    for _ in range(200):
        vessel.step(dt_seconds=30.0)
        if 26.60 <= vessel.longitude <= 27.05 and 38.30 <= vessel.latitude <= 38.70:
            entered = True
            break
    assert entered is True, f"Vessel did not enter MEZ-AEGEAN-04: ({vessel.latitude}, {vessel.longitude})"


def test_envelope_matches_canonical_json_schema() -> None:
    schema_path = _repo_root() / "docs" / "schemas" / "telemetry-envelope.schema.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    cfg = SimulatorConfig(fault_rate=0.0)
    engine = ScenarioEngine(cfg, seed=99)

    for rec in engine.stream(count=10):
        env = json.loads(rec.value.decode("utf-8"))
        assert set(schema["required"]).issubset(env.keys())
        assert set(schema["properties"]["bindingInformation"]["required"]).issubset(
            env["bindingInformation"].keys()
        )
        assert set(schema["properties"]["confidentialityLabel"]["required"]).issubset(
            env["confidentialityLabel"].keys()
        )
        assert set(schema["properties"]["payload"]["required"]).issubset(env["payload"].keys())


def test_simulator_sustains_phase1_exit_gate_throughput() -> None:
    """PROJECT.md Phase 1 Exit Gate: simulator sustains >= 1,000 msg/s."""
    cfg = SimulatorConfig.from_env()
    assert cfg.events_per_sec >= 1000
    emitted, elapsed, rate = run_benchmark(cfg, message_count=3000)
    assert emitted == 3000
    assert rate >= 1000.0, f"Expected >= 1,000 msg/s, achieved {rate:.1f} msg/s in {elapsed:.3f}s"
