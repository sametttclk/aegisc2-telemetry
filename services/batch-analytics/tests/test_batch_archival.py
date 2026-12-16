"""V-Model TC-10 verification tests for Spark Lakehouse archival & classification partitioning."""

from __future__ import annotations

from pathlib import Path

from batch.jobs.archive_telemetry import (
    compute_daily_kpis,
    reconcile_partition_directory,
    write_partitioned_archive,
)
from batch.schemas.telemetry_schema import extract_partition_key


def _make_record(track_id: str, domain: str, classification: str, speed: float, event_iso: str) -> dict:
    return {
        "trackId": track_id,
        "domain": domain,
        "platformIdentifier": track_id.split(":")[1],
        "callsign": "CALL01",
        "latitude": 38.4237,
        "longitude": 27.1428,
        "altitudeMeters": 8500.0 if domain == "AIR" else 0.0,
        "speedKnots": speed,
        "headingDegrees": 265.0,
        "eventTimeEpochMs": 1796285730100,
        "eventTimeIso": event_iso,
        "ingestedAtEpochMs": 1796285730150,
        "classification": classification,
        "releasableTo": ["PUBLIC"] if classification == "UNCLASSIFIED" else ["NATO", "TUR"],
        "stanagBindingHash": "a" * 64,
    }


def test_partition_key_extraction_matches_architecture_layout() -> None:
    rec = _make_record("ADSB:4BA110", "AIR", "UNCLASSIFIED", 430.5, "2026-12-03T08:15:30.100Z")
    pk = extract_partition_key(rec)
    assert pk.relative_dir() == "domain=AIR/classification=UNCLASSIFIED/event_date=2026-12-03/hour=08"


def test_tc10_classification_partitioning_and_exact_row_reconciliation(tmp_path: Path) -> None:
    """
    V_MODEL_TEST_PLAN.md TC-10:
    - 2,000 UNCLASSIFIED AIR records + 500 NATO_SECRET MARITIME records for 2026-12-03 hour=08
    - Exact directory segregation by (domain, classification, event_date, hour)
    - Zero NATO_SECRET rows inside UNCLASSIFIED partitions
    - Exact row counts reconciled
    """
    air_records = [
        _make_record(f"ADSB:4BA{i % 10:03d}", "AIR", "UNCLASSIFIED", 430.0, "2026-12-03T08:15:30.100Z")
        for i in range(2000)
    ]
    maritime_records = [
        _make_record(f"AIS:2710448{i % 10:02d}", "MARITIME", "NATO_SECRET", 19.5, "2026-12-03T08:42:10.000Z")
        for i in range(500)
    ]
    all_records = air_records + maritime_records

    counts = write_partitioned_archive(all_records, tmp_path)

    expected_air_dir = "domain=AIR/classification=UNCLASSIFIED/event_date=2026-12-03/hour=08"
    expected_sea_dir = "domain=MARITIME/classification=NATO_SECRET/event_date=2026-12-03/hour=08"

    assert set(counts.keys()) == {expected_air_dir, expected_sea_dir}
    assert counts[expected_air_dir] == 2000
    assert counts[expected_sea_dir] == 500

    reconciled = reconcile_partition_directory(tmp_path)
    assert reconciled == {
        ("AIR", "UNCLASSIFIED"): 2000,
        ("MARITIME", "NATO_SECRET"): 500,
    }

    kpis = compute_daily_kpis(all_records)
    assert len(kpis) == 2
    assert kpis[0]["domain"] == "AIR"
    assert kpis[0]["record_count"] == 2000
    assert kpis[0]["unique_platform_count"] == 10
    assert kpis[1]["domain"] == "MARITIME"
    assert kpis[1]["record_count"] == 500
    assert kpis[1]["unique_platform_count"] == 10
