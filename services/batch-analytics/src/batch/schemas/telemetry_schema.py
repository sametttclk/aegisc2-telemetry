"""Canonical Lakehouse partition layout constants for AegisC2 Telemetry."""

LAKEHOUSE_WAREHOUSE_URI = "s3a://aegisc2-lakehouse/warehouse/aegisc2"
TELEMETRY_ARCHIVE_TABLE = "aegisc2.telemetry_archive"
PARTITION_COLUMNS = ("domain", "classification", "event_date", "hour")
SOURCE_KAFKA_TOPIC = "telemetry.normalized"
