package com.aegisc2.stream.model;

import java.io.Serializable;

/** 10-second Tumbling Event-Time Window track kinematic summary for COP smoothing. */
public record TrackWindowSummary(
        String trackId,
        String domain,
        long windowStartEpochMs,
        long windowEndEpochMs,
        int sampleCount,
        double minSpeedKnots,
        double maxSpeedKnots,
        double avgSpeedKnots,
        double latestLatitude,
        double latestLongitude,
        double latestAltitudeMeters,
        double latestHeadingDegrees,
        ClassificationLevel classification
) implements Serializable {
}
