"""CLI entry point for AegisC2 Telemetry Simulator."""

from __future__ import annotations

import argparse
import logging
import sys

from simulator.config import SimulatorConfig
from simulator.producer import run_benchmark, run_kafka_producer


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="AegisC2 ADS-B & AIS Telemetry Simulator")
    parser.add_argument("--dry-run", action="store_true", help="Run local generation benchmark without Kafka")
    parser.add_argument("--count", type=int, default=None, help="Maximum messages to produce")
    parser.add_argument("--rate", type=int, default=None, help="Target events/sec override")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    cfg = SimulatorConfig.from_env()
    if args.rate is not None:
        cfg = SimulatorConfig(
            kafka_bootstrap_servers=cfg.kafka_bootstrap_servers,
            stanag_hmac_key_id=cfg.stanag_hmac_key_id,
            stanag_hmac_secret=cfg.stanag_hmac_secret,
            events_per_sec=args.rate,
            fault_rate=cfg.fault_rate,
            scenario=cfg.scenario,
            originator_id=cfg.originator_id,
        )

    if args.dry_run:
        target = args.count or 2000
        emitted, elapsed, rate = run_benchmark(cfg, message_count=target)
        print(f"Dry-run completed: emitted={emitted} elapsed={elapsed:.3f}s rate={rate:.1f} msg/s")
        return 0 if rate >= 1000.0 else 1

    run_kafka_producer(cfg, max_messages=args.count)
    return 0


if __name__ == "__main__":
    sys.exit(main())
