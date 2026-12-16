package com.aegisc2.stream.model;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

/** Restricted polygon update broadcast over compacted control.geofence.updates topic. */
public record RestrictedZoneDefinition(
        String zoneId,
        String zoneCode,
        String name,
        String zoneType,
        String boundaryWkt,
        double minAltitudeMeters,
        double maxAltitudeMeters,
        ClassificationLevel classification,
        List<String> releasableTo,
        boolean active
) implements Serializable {
    public RestrictedZoneDefinition {
        releasableTo = releasableTo == null ? new ArrayList<>() : new ArrayList<>(releasableTo);
    }
}
