"""Apache Spark & Parquet/Iceberg Lakehouse cold-storage archival job (ARCHITECTURE.md Section 4.3)."""

from __future__ import annotations

import argparse
import json
import logging
import os
import uuid
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterable

from batch.schemas.telemetry_schema import (
    DAILY_MISSION_KPIS_TABLE,
    LAKEHOUSE_WAREHOUSE_URI,
    PARTITION_COLUMNS,
    SOURCE_KAFKA_TOPIC,
    TELEMETRY_ARCHIVE_TABLE,
    PartitionKey,
    build_spark_telemetry_schema,
    extract_partition_key,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
logger = logging.getLogger("aegisc2.batch.archive")


def compute_daily_kpis(records: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Computes aggregated daily mission KPIs grouped by (domain, classification, event_date)."""
    grouped: dict[tuple[str, str, str], dict[str, Any]] = {}
    for rec in records:
        pk = extract_partition_key(rec)
        key = (pk.domain, pk.classification, pk.event_date)
        bucket = grouped.setdefault(
            key,
            {
                "domain": pk.domain,
                "classification": pk.classification,
                "event_date": pk.event_date,
                "record_count": 0,
                "unique_tracks": set(),
                "speed_sum": 0.0,
                "max_speed_knots": 0.0,
            },
        )
        speed = float(rec.get("speedKnots", 0.0))
        bucket["record_count"] += 1
        bucket["unique_tracks"].add(str(rec["trackId"]))
        bucket["speed_sum"] += speed
        bucket["max_speed_knots"] = max(bucket["max_speed_knots"], speed)

    kpis: list[dict[str, Any]] = []
    for key in sorted(grouped.keys()):
        b = grouped[key]
        count = b["record_count"]
        kpis.append(
            {
                "domain": b["domain"],
                "classification": b["classification"],
                "event_date": b["event_date"],
                "record_count": count,
                "unique_platform_count": len(b["unique_tracks"]),
                "avg_speed_knots": round(b["speed_sum"] / count, 2) if count else 0.0,
                "max_speed_knots": round(b["max_speed_knots"], 2),
            }
        )
    return kpis


def write_partitioned_archive(
    records: Iterable[dict[str, Any]],
    output_root: Path,
) -> dict[str, int]:
    """
    Writes Zstd-compressed Apache Parquet files (via PyArrow when available) into the exact
    AegisC2 Iceberg/Hive directory layout:
      <output_root>/data/domain=<D>/classification=<C>/event_date=<YYYY-MM-DD>/hour=<HH>/part-00000-<uuid>.zstd.parquet
    Returns exact row count per relative partition path for reconciliation.
    """
    partitions: dict[PartitionKey, list[dict[str, Any]]] = defaultdict(list)
    for rec in records:
        pk = extract_partition_key(rec)
        partitions[pk].append(rec)

    data_root = output_root / "data"
    counts: dict[str, int] = {}

    try:
        import pyarrow as pa
        import pyarrow.parquet as pq

        use_parquet = True
    except ImportError:
        use_parquet = False

    for pk, rows in sorted(partitions.items(), key=lambda item: item[0].relative_dir()):
        part_dir = data_root / pk.relative_dir()
        part_dir.mkdir(parents=True, exist_ok=True)
        file_id = uuid.uuid4().hex[:12]

        if use_parquet:
            table = pa.Table.from_pylist(rows)
            out_file = part_dir / f"part-00000-{file_id}.zstd.parquet"
            pq.write_table(table, out_file, compression="zstd")
        else:
            out_file = part_dir / f"part-00000-{file_id}.jsonl"
            with out_file.open("w", encoding="utf-8") as fh:
                for row in rows:
                    fh.write(json.dumps(row, separators=(",", ":")) + "\n")

        counts[pk.relative_dir()] = len(rows)

    return counts


def reconcile_partition_directory(output_root: Path) -> dict[tuple[str, str], int]:
    """
    Reads archived partition directories and asserts zero cross-classification contamination:
    every row inside classification=<C> must carry classification == <C>.
    """
    data_root = output_root / "data"
    totals: dict[tuple[str, str], int] = defaultdict(int)

    try:
        import pyarrow.parquet as pq

        has_pyarrow = True
    except ImportError:
        has_pyarrow = False

    for file_path in sorted(data_root.rglob("part-*")):
        parts = {seg.split("=", 1)[0]: seg.split("=", 1)[1] for seg in file_path.parts if "=" in seg}
        expected_domain = parts["domain"]
        expected_class = parts["classification"]

        if file_path.suffix == ".parquet" and has_pyarrow:
            rows = pq.read_table(file_path).to_pylist()
        else:
            rows = [json.loads(line) for line in file_path.read_text(encoding="utf-8").splitlines() if line.strip()]

        for row in rows:
            if row["domain"] != expected_domain or row["classification"] != expected_class:
                raise AssertionError(
                    f"Partition isolation breach in {file_path}: "
                    f"expected ({expected_domain}, {expected_class}), found ({row['domain']}, {row['classification']})"
                )
        totals[(expected_domain, expected_class)] += len(rows)

    return dict(totals)


def run_spark_archival(
    kafka_bootstrap: str,
    minio_endpoint: str,
    minio_access_key: str,
    minio_secret_key: str,
    warehouse_uri: str = LAKEHOUSE_WAREHOUSE_URI,
) -> None:
    """Production Apache Spark batch job reading telemetry.normalized and writing Zstd Parquet/Iceberg to MinIO."""
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    spark = (
        SparkSession.builder.appName("AegisC2-Telemetry-Lakehouse-Archival")
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", minio_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.parquet.block.size", str(128 * 1024 * 1024))
        .getOrCreate()
    )

    try:
        schema = build_spark_telemetry_schema()
        raw_df = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", kafka_bootstrap)
            .option("subscribe", SOURCE_KAFKA_TOPIC)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )

        parsed_df = (
            raw_df.select(F.from_json(F.col("value").cast("string"), schema).alias("data"))
            .select("data.*")
            .withColumn("event_ts", F.to_timestamp("eventTimeIso"))
            .withColumn("event_date", F.date_format("event_ts", "yyyy-MM-dd"))
            .withColumn("hour", F.date_format("event_ts", "HH"))
            .drop("event_ts")
        )

        archive_path = f"{warehouse_uri}/telemetry_archive/data"
        (
            parsed_df.repartition(*PARTITION_COLUMNS)
            .write.mode("append")
            .partitionBy(*PARTITION_COLUMNS)
            .parquet(archive_path)
        )

        kpis_df = parsed_df.groupBy("domain", "classification", "event_date").agg(
            F.count("*").alias("record_count"),
            F.countDistinct("trackId").alias("unique_platform_count"),
            F.round(F.avg("speedKnots"), 2).alias("avg_speed_knots"),
            F.round(F.max("speedKnots"), 2).alias("max_speed_knots"),
        )
        kpis_df.write.mode("overwrite").partitionBy("event_date").parquet(f"{warehouse_uri}/daily_mission_kpis")
        logger.info("Spark archival completed: table=%s kpis=%s", TELEMETRY_ARCHIVE_TABLE, DAILY_MISSION_KPIS_TABLE)
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="AegisC2 Spark Lakehouse Archival Job")
    parser.add_argument("--dry-run", action="store_true", help="Print configured Lakehouse contract without Spark")
    args = parser.parse_args(argv)

    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    minio_user = os.getenv("MINIO_ROOT_USER", "aegisc2_minio")
    minio_pass = os.getenv("MINIO_ROOT_PASSWORD", "aegisc2_minio_dev_2026")

    if args.dry_run:
        logger.info(
            "AegisC2 Spark archival ready: source=%s target=%s uri=%s partitions=%s",
            SOURCE_KAFKA_TOPIC,
            TELEMETRY_ARCHIVE_TABLE,
            LAKEHOUSE_WAREHOUSE_URI,
            PARTITION_COLUMNS,
        )
        return 0

    run_spark_archival(kafka_bootstrap, minio_endpoint, minio_user, minio_pass)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
