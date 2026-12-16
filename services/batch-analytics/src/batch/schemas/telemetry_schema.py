"""Canonical Lakehouse partition layout and schemas for AegisC2 Telemetry (ARCHITECTURE.md Section 4.3)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

LAKEHOUSE_WAREHOUSE_URI = "s3a://aegisc2-lakehouse/warehouse/aegisc2"
TELEMETRY_ARCHIVE_TABLE = "aegisc2.telemetry_archive"
DAILY_MISSION_KPIS_TABLE = "aegisc2.daily_mission_kpis"
PARTITION_COLUMNS = ("domain", "classification", "event_date", "hour")
SOURCE_KAFKA_TOPIC = "telemetry.normalized"
VALID_DOMAINS = frozenset({"AIR", "MARITIME"})
VALID_CLASSIFICATIONS = frozenset({
    "UNCLASSIFIED",
    "NATO_RESTRICTED",
    "NATO_CONFIDENTIAL",
    "NATO_SECRET",
})


@dataclass(frozen=True, slots=True)
class PartitionKey:
    domain: str
    classification: str
    event_date: str
    hour: str

    def relative_dir(self) -> str:
        return (
            f"domain={self.domain}/"
            f"classification={self.classification}/"
            f"event_date={self.event_date}/"
            f"hour={self.hour}"
        )


def extract_partition_key(record: dict[str, Any]) -> PartitionKey:
    """Extracts and validates (domain, classification, event_date, hour) from a normalized track record."""
    domain = str(record["domain"]).upper()
    if domain not in VALID_DOMAINS:
        raise ValueError(f"Unsupported domain for Lakehouse partitioning: {domain}")

    classification = str(record["classification"]).upper()
    if classification not in VALID_CLASSIFICATIONS:
        raise ValueError(f"Unsupported STANAG classification for Lakehouse partitioning: {classification}")

    event_time_iso = str(record["eventTimeIso"]).replace("Z", "+00:00")
    dt = datetime.fromisoformat(event_time_iso).astimezone(timezone.utc)
    return PartitionKey(
        domain=domain,
        classification=classification,
        event_date=dt.strftime("%Y-%m-%d"),
        hour=dt.strftime("%H"),
    )


def build_spark_telemetry_schema():
    """Returns PySpark StructType for telemetry.normalized records (lazy import for non-Spark test hosts)."""
    from pyspark.sql.types import (
        ArrayType,
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("trackId", StringType(), False),
            StructField("domain", StringType(), False),
            StructField("platformIdentifier", StringType(), False),
            StructField("callsign", StringType(), True),
            StructField("latitude", DoubleType(), False),
            StructField("longitude", DoubleType(), False),
            StructField("altitudeMeters", DoubleType(), False),
            StructField("speedKnots", DoubleType(), False),
            StructField("headingDegrees", DoubleType(), False),
            StructField("eventTimeEpochMs", LongType(), False),
            StructField("eventTimeIso", StringType(), False),
            StructField("ingestedAtEpochMs", LongType(), False),
            StructField("classification", StringType(), False),
            StructField("releasableTo", ArrayType(StringType()), False),
            StructField("stanagBindingHash", StringType(), False),
        ]
    )
