"""Kafka producer runner with live streaming, dry-run, and throughput benchmark modes."""

from __future__ import annotations

import logging
import time

from simulator.config import SimulatorConfig
from simulator.scenarios.engine import ScenarioEngine

logger = logging.getLogger("aegisc2.simulator.producer")


def run_benchmark(config: SimulatorConfig, message_count: int = 2000) -> tuple[int, float, float]:
    """Generates and signs `message_count` records in-memory to verify >= 1,000 msg/s generation SLA."""
    engine = ScenarioEngine(config, seed=42)
    start = time.perf_counter()
    emitted = 0
    for _ in engine.stream(count=message_count):
        emitted += 1
    elapsed = max(time.perf_counter() - start, 1e-6)
    rate = emitted / elapsed
    return emitted, elapsed, rate


def run_kafka_producer(config: SimulatorConfig, max_messages: int | None = None) -> int:
    """Streams ADS-B & AIS telemetry envelopes to Apache Kafka (KRaft) keyed by ICAO24 / MMSI."""
    from confluent_kafka import Producer  # Imported lazily so dry-run/tests work without librdkafka

    producer = Producer(
        {
            "bootstrap.servers": config.kafka_bootstrap_servers,
            "compression.type": "lz4",
            "linger.ms": 5,
            "batch.num.messages": 500,
            "acks": "1",
        }
    )

    engine = ScenarioEngine(config)
    target_rate = max(1, config.events_per_sec)
    batch_size = min(200, target_rate)
    batch_interval = batch_size / target_rate

    sent = 0
    logger.info(
        "Starting telemetry simulator -> kafka=%s target_rate=%d msg/s fault_rate=%.2f%% scenario=%s",
        config.kafka_bootstrap_servers,
        target_rate,
        config.fault_rate * 100.0,
        config.scenario,
    )

    try:
        while max_messages is None or sent < max_messages:
            window_start = time.perf_counter()
            for _ in range(batch_size):
                if max_messages is not None and sent >= max_messages:
                    break
                record = engine.next_record()
                try:
                    producer.produce(
                        topic=record.topic,
                        key=record.key.encode("utf-8"),
                        value=record.value,
                    )
                except BufferError:
                    producer.poll(0.1)
                    producer.produce(
                        topic=record.topic,
                        key=record.key.encode("utf-8"),
                        value=record.value,
                    )
                sent += 1

            producer.poll(0)
            elapsed = time.perf_counter() - window_start
            if elapsed < batch_interval:
                time.sleep(batch_interval - elapsed)

            if sent % (target_rate * 5) == 0:
                logger.info("Published %d telemetry records", sent)
    except KeyboardInterrupt:
        logger.info("Shutdown signal received after %d records.", sent)
    finally:
        producer.flush(10.0)

    return sent
