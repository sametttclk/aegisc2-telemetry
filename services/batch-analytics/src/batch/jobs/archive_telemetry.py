"""Phase 1 skeleton for Apache Spark Lakehouse archival job (implemented in Phase 2)."""

from __future__ import annotations

import logging
from batch.schemas.telemetry_schema import (
    LAKEHOUSE_WAREHOUSE_URI,
    PARTITION_COLUMNS,
    SOURCE_KAFKA_TOPIC,
    TELEMETRY_ARCHIVE_TABLE,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("aegisc2.batch.archive")


def main() -> None:
    logger.info(
        "AegisC2 Spark archival skeleton initialized: source=%s target=%s uri=%s partitions=%s",
        SOURCE_KAFKA_TOPIC,
        TELEMETRY_ARCHIVE_TABLE,
        LAKEHOUSE_WAREHOUSE_URI,
        PARTITION_COLUMNS,
    )


if __name__ == "__main__":
    main()
