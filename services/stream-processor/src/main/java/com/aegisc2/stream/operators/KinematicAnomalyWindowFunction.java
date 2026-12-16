package com.aegisc2.stream.operators;

import com.aegisc2.stream.model.GeofenceAlertEvent;
import com.aegisc2.stream.model.NormalizedTrackEvent;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * 60-second Sliding Event-Time Window (10-second slide) kinematic anomaly detector.
 * Implements thresholds defined in ARCHITECTURE.md Section 2.2 & V_MODEL_TEST_PLAN.md TC-08:
 * - Maritime reported speed > 50 knots or implied jump speed > 80 knots
 * - Airborne vertical rate > 25,000 ft/min (~127.0 m/s) or implied ground speed > 1,800 knots
 */
public class KinematicAnomalyWindowFunction
        extends ProcessWindowFunction<NormalizedTrackEvent, GeofenceAlertEvent, String, TimeWindow> {

    private static final double EARTH_RADIUS_NM = 3440.065;
    private static final double MARITIME_MAX_REPORTED_KNOTS = 50.0;
    private static final double MARITIME_MAX_IMPLIED_KNOTS = 80.0;
    private static final double AIR_MAX_IMPLIED_KNOTS = 1800.0;
    private static final double AIR_MAX_VERTICAL_RATE_MPS = 127.0; // 25,000 ft/min

    @Override
    public void process(
            String trackId,
            Context context,
            Iterable<NormalizedTrackEvent> elements,
            Collector<GeofenceAlertEvent> out
    ) {
        List<NormalizedTrackEvent> sorted = new ArrayList<>();
        for (NormalizedTrackEvent event : elements) {
            sorted.add(event);
        }
        if (sorted.isEmpty()) {
            return;
        }
        sorted.sort(Comparator.comparingLong(NormalizedTrackEvent::eventTimeEpochMs));

        NormalizedTrackEvent latest = sorted.get(sorted.size() - 1);
        boolean isMaritime = "MARITIME".equalsIgnoreCase(latest.domain());

        double maxReportedSpeed = 0.0;
        double maxImpliedSpeedKnots = 0.0;
        double maxVerticalRateMps = 0.0;

        for (int i = 0; i < sorted.size(); i++) {
            NormalizedTrackEvent curr = sorted.get(i);
            maxReportedSpeed = Math.max(maxReportedSpeed, curr.speedKnots());
            if (i > 0) {
                NormalizedTrackEvent prev = sorted.get(i - 1);
                double dtSec = (curr.eventTimeEpochMs() - prev.eventTimeEpochMs()) / 1000.0;
                if (dtSec > 0.05) {
                    double distNm = haversineNm(
                            prev.latitude(), prev.longitude(),
                            curr.latitude(), curr.longitude()
                    );
                    double impliedKnots = (distNm / dtSec) * 3600.0;
                    maxImpliedSpeedKnots = Math.max(maxImpliedSpeedKnots, impliedKnots);

                    double verticalRateMps = Math.abs(curr.altitudeMeters() - prev.altitudeMeters()) / dtSec;
                    maxVerticalRateMps = Math.max(maxVerticalRateMps, verticalRateMps);
                }
            }
        }

        if (isMaritime) {
            if (maxImpliedSpeedKnots > MARITIME_MAX_IMPLIED_KNOTS) {
                emitAlert(out, latest, GeofenceAlertEvent.TYPE_SPOOFING_SUSPECTED,
                        GeofenceAlertEvent.SEVERITY_CRITICAL,
                        Map.of(
                                "impliedSpeedKnots", round2(maxImpliedSpeedKnots),
                                "reportedSpeedKnots", round2(maxReportedSpeed),
                                "windowMs", context.window().getEnd() - context.window().getStart()
                        ));
                return;
            }
            if (maxReportedSpeed > MARITIME_MAX_REPORTED_KNOTS) {
                emitAlert(out, latest, GeofenceAlertEvent.TYPE_SPEED_ANOMALY,
                        GeofenceAlertEvent.SEVERITY_HIGH,
                        Map.of(
                                "reportedSpeedKnots", round2(maxReportedSpeed),
                                "thresholdKnots", MARITIME_MAX_REPORTED_KNOTS
                        ));
            }
        } else {
            if (maxImpliedSpeedKnots > AIR_MAX_IMPLIED_KNOTS) {
                emitAlert(out, latest, GeofenceAlertEvent.TYPE_SPOOFING_SUSPECTED,
                        GeofenceAlertEvent.SEVERITY_CRITICAL,
                        Map.of(
                                "impliedSpeedKnots", round2(maxImpliedSpeedKnots),
                                "thresholdKnots", AIR_MAX_IMPLIED_KNOTS
                        ));
                return;
            }
            if (maxVerticalRateMps > AIR_MAX_VERTICAL_RATE_MPS) {
                emitAlert(out, latest, GeofenceAlertEvent.TYPE_ALTITUDE_ANOMALY,
                        GeofenceAlertEvent.SEVERITY_HIGH,
                        Map.of(
                                "verticalRateMps", round2(maxVerticalRateMps),
                                "thresholdMps", AIR_MAX_VERTICAL_RATE_MPS
                        ));
            }
        }
    }

    private static void emitAlert(
            Collector<GeofenceAlertEvent> out,
            NormalizedTrackEvent latest,
            String alertType,
            String severity,
            Map<String, Object> details
    ) {
        long nowMs = System.currentTimeMillis();
        long latencyMs = Math.max(0L, nowMs - latest.ingestedAtEpochMs());
        out.collect(new GeofenceAlertEvent(
                UUID.randomUUID().toString(),
                latest.trackId(),
                null,
                null,
                alertType,
                severity,
                latest.classification(),
                latest.releasableTo(),
                latest.longitude(),
                latest.latitude(),
                Instant.ofEpochMilli(nowMs).toString(),
                latencyMs,
                new LinkedHashMap<>(details)
        ));
    }

    public static double haversineNm(double lat1Deg, double lon1Deg, double lat2Deg, double lon2Deg) {
        double dLat = Math.toRadians(lat2Deg - lat1Deg);
        double dLon = Math.toRadians(lon2Deg - lon1Deg);
        double lat1 = Math.toRadians(lat1Deg);
        double lat2 = Math.toRadians(lat2Deg);

        double a = Math.sin(dLat / 2.0) * Math.sin(dLat / 2.0)
                + Math.cos(lat1) * Math.cos(lat2) * Math.sin(dLon / 2.0) * Math.sin(dLon / 2.0);
        double c = 2.0 * Math.atan2(Math.sqrt(a), Math.sqrt(Math.max(0.0, 1.0 - a)));
        return EARTH_RADIUS_NM * c;
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }
}
