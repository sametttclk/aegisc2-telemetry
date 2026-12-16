package com.aegisc2.stream.model;

import java.io.Serializable;

/** Dead Letter Queue envelope emitted to dlq.telemetry.invalid with diagnostic metadata. */
public record DlqRecord(
        String sourceKey,
        String originalTopic,
        String reason,
        String stage,
        String failedAtIso,
        String rawPayload
) implements Serializable {
    public static final String REASON_MALFORMED_NMEA = "MALFORMED_NMEA";
    public static final String REASON_SCHEMA_VIOLATION = "SCHEMA_VIOLATION";
    public static final String REASON_COORDINATE_OUT_OF_RANGE = "COORDINATE_OUT_OF_RANGE";
    public static final String REASON_STANAG_SIGNATURE_INVALID = "STANAG_SIGNATURE_INVALID";
}
