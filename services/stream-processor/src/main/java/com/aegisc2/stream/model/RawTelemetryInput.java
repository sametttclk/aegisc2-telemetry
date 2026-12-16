package com.aegisc2.stream.model;

import java.io.Serializable;

/** Raw Kafka record entering the Flink validation pipeline. */
public record RawTelemetryInput(
        String topic,
        String key,
        String rawPayload,
        long ingestedAtEpochMs
) implements Serializable {
}
