package com.aegisc2.stream.model;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/** Validated, STANAG 4778 signature-verified canonical track observation. */
public record NormalizedTrackEvent(
        String trackId,
        String domain,
        String platformIdentifier,
        String callsign,
        double latitude,
        double longitude,
        double altitudeMeters,
        double speedKnots,
        double headingDegrees,
        long eventTimeEpochMs,
        String eventTimeIso,
        long ingestedAtEpochMs,
        ClassificationLevel classification,
        List<String> releasableTo,
        String stanagBindingHash,
        String stanagEnvelopeJson
) implements Serializable {
    public NormalizedTrackEvent {
        // Use Kryo-copyable ArrayList for Flink state/operator serialization compatibility
        releasableTo = releasableTo == null ? new ArrayList<>() : new ArrayList<>(releasableTo);
    }
}
