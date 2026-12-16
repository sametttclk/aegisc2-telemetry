package com.aegisc2.stream.model;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Real-time geofence incursion or kinematic anomaly alarm emitted to alerts.geofence.violation. */
public record GeofenceAlertEvent(
        String alertId,
        String trackId,
        String zoneId,
        String zoneCode,
        String alertType,
        String severity,
        ClassificationLevel classification,
        List<String> releasableTo,
        double violationLon,
        double violationLat,
        String detectedAtIso,
        long latencyMs,
        Map<String, Object> details
) implements Serializable {
    public GeofenceAlertEvent {
        releasableTo = releasableTo == null ? new ArrayList<>() : new ArrayList<>(releasableTo);
        details = details == null ? new LinkedHashMap<>() : new LinkedHashMap<>(details);
    }
    public static final String TYPE_GEOFENCE_ENTRY = "GEOFENCE_ENTRY";
    public static final String TYPE_GEOFENCE_DWELL = "GEOFENCE_DWELL";
    public static final String TYPE_SPEED_ANOMALY = "SPEED_ANOMALY";
    public static final String TYPE_ALTITUDE_ANOMALY = "ALTITUDE_ANOMALY";
    public static final String TYPE_SPOOFING_SUSPECTED = "SPOOFING_SUSPECTED";

    public static final String SEVERITY_LOW = "LOW";
    public static final String SEVERITY_MEDIUM = "MEDIUM";
    public static final String SEVERITY_HIGH = "HIGH";
    public static final String SEVERITY_CRITICAL = "CRITICAL";
}
