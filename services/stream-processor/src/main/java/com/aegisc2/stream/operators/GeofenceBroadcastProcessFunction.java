package com.aegisc2.stream.operators;

import com.aegisc2.stream.model.ClassificationLevel;
import com.aegisc2.stream.model.GeofenceAlertEvent;
import com.aegisc2.stream.model.NormalizedTrackEvent;
import com.aegisc2.stream.model.RestrictedZoneDefinition;
import org.apache.flink.api.common.state.BroadcastState;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ReadOnlyBroadcastState;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.PrecisionModel;
import org.locationtech.jts.index.strtree.STRtree;
import org.locationtech.jts.io.WKTReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Real-time Broadcast State geofence incursion & dwell evaluator backed by JTS STRtree.
 * Evaluates WGS84 polygons + 3D altitude bands in-memory for sub-500ms p99 SLA.
 */
public class GeofenceBroadcastProcessFunction extends KeyedBroadcastProcessFunction<
        String, NormalizedTrackEvent, RestrictedZoneDefinition, GeofenceAlertEvent> {

    private static final Logger LOG = LoggerFactory.getLogger(GeofenceBroadcastProcessFunction.class);
    private static final long DEFAULT_DWELL_THRESHOLD_MS = 60_000L;

    public static final MapStateDescriptor<String, RestrictedZoneDefinition> GEOFENCE_BROADCAST_DESC =
            new MapStateDescriptor<>(
                    "restricted-zones-broadcast",
                    BasicTypeInfo.STRING_TYPE_INFO,
                    TypeInformation.of(RestrictedZoneDefinition.class)
            );

    private final long dwellThresholdMs;

    private transient MapState<String, Long> zoneEnteredAtState;
    private transient MapState<String, Boolean> zoneDwellEmittedState;
    private transient GeometryFactory geometryFactory;
    private transient WKTReader wktReader;
    private transient STRtree spatialIndex;
    private transient Map<String, IndexedZone> activeZoneCache;

    public GeofenceBroadcastProcessFunction() {
        this(DEFAULT_DWELL_THRESHOLD_MS);
    }

    public GeofenceBroadcastProcessFunction(long dwellThresholdMs) {
        this.dwellThresholdMs = dwellThresholdMs;
    }

    @Override
    public void open(Configuration parameters) {
        this.zoneEnteredAtState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("zone-entered-at", String.class, Long.class)
        );
        this.zoneDwellEmittedState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("zone-dwell-emitted", String.class, Boolean.class)
        );
        this.geometryFactory = new GeometryFactory(new PrecisionModel(), 4326);
        this.wktReader = new WKTReader(this.geometryFactory);
        this.activeZoneCache = new HashMap<>();
        this.spatialIndex = new STRtree();
    }

    @Override
    public void processBroadcastElement(
            RestrictedZoneDefinition zone,
            Context ctx,
            Collector<GeofenceAlertEvent> out
    ) throws Exception {
        if (zone == null || zone.zoneId() == null) {
            return;
        }
        BroadcastState<String, RestrictedZoneDefinition> state = ctx.getBroadcastState(GEOFENCE_BROADCAST_DESC);
        if (!zone.active()) {
            state.remove(zone.zoneId());
        } else {
            state.put(zone.zoneId(), zone);
        }
        rebuildSpatialIndex(state);
    }

    @Override
    public void processElement(
            NormalizedTrackEvent event,
            ReadOnlyContext ctx,
            Collector<GeofenceAlertEvent> out
    ) throws Exception {
        if (activeZoneCache.isEmpty()) {
            rebuildSpatialIndex(ctx.getBroadcastState(GEOFENCE_BROADCAST_DESC));
        }

        Point pt = geometryFactory.createPoint(new Coordinate(event.longitude(), event.latitude()));
        @SuppressWarnings("unchecked")
        List<IndexedZone> candidates = spatialIndex.query(new Envelope(pt.getCoordinate()));

        Map<String, IndexedZone> currentlyInside = new HashMap<>();
        for (IndexedZone candidate : candidates) {
            RestrictedZoneDefinition z = candidate.definition;
            boolean withinAltitude = event.altitudeMeters() >= z.minAltitudeMeters()
                    && event.altitudeMeters() <= z.maxAltitudeMeters();
            if (withinAltitude && candidate.geometry.covers(pt)) {
                currentlyInside.put(z.zoneId(), candidate);
            }
        }

        // Handle zone exits (clear presence state when track leaves a previously entered zone)
        List<String> trackedZoneIds = new java.util.ArrayList<>();
        for (String zoneId : zoneEnteredAtState.keys()) {
            trackedZoneIds.add(zoneId);
        }
        for (String trackedId : trackedZoneIds) {
            if (!currentlyInside.containsKey(trackedId)) {
                zoneEnteredAtState.remove(trackedId);
                zoneDwellEmittedState.remove(trackedId);
            }
        }

        // Handle zone entries & dwell transitions
        for (IndexedZone inside : currentlyInside.values()) {
            RestrictedZoneDefinition z = inside.definition;
            Long enteredAt = zoneEnteredAtState.get(z.zoneId());
            if (enteredAt == null) {
                zoneEnteredAtState.put(z.zoneId(), event.eventTimeEpochMs());
                zoneDwellEmittedState.put(z.zoneId(), Boolean.FALSE);
                emitGeofenceAlert(out, event, z, GeofenceAlertEvent.TYPE_GEOFENCE_ENTRY,
                        GeofenceAlertEvent.SEVERITY_CRITICAL, 0L);
            } else {
                long dwellMs = event.eventTimeEpochMs() - enteredAt;
                boolean alreadyEmitted = Boolean.TRUE.equals(zoneDwellEmittedState.get(z.zoneId()));
                if (!alreadyEmitted && dwellMs >= dwellThresholdMs) {
                    zoneDwellEmittedState.put(z.zoneId(), Boolean.TRUE);
                    emitGeofenceAlert(out, event, z, GeofenceAlertEvent.TYPE_GEOFENCE_DWELL,
                            GeofenceAlertEvent.SEVERITY_HIGH, dwellMs);
                }
            }
        }
    }

    private void rebuildSpatialIndex(ReadOnlyBroadcastState<String, RestrictedZoneDefinition> state) throws Exception {
        STRtree newTree = new STRtree();
        Map<String, IndexedZone> newCache = new HashMap<>();
        for (Map.Entry<String, RestrictedZoneDefinition> entry : state.immutableEntries()) {
            RestrictedZoneDefinition z = entry.getValue();
            if (z == null || !z.active() || z.boundaryWkt() == null) {
                continue;
            }
            try {
                Geometry geom = wktReader.read(z.boundaryWkt());
                if (geom.isValid()) {
                    IndexedZone indexed = new IndexedZone(z, geom);
                    newTree.insert(geom.getEnvelopeInternal(), indexed);
                    newCache.put(z.zoneId(), indexed);
                }
            } catch (Exception ex) {
                LOG.warn("Skipping invalid WKT polygon for zone {}: {}", z.zoneCode(), ex.getMessage());
            }
        }
        newTree.build();
        this.spatialIndex = newTree;
        this.activeZoneCache = newCache;
    }

    private static void emitGeofenceAlert(
            Collector<GeofenceAlertEvent> out,
            NormalizedTrackEvent event,
            RestrictedZoneDefinition zone,
            String alertType,
            String severity,
            long dwellMs
    ) {
        long nowMs = System.currentTimeMillis();
        long latencyMs = Math.max(0L, nowMs - event.ingestedAtEpochMs());

        // Alert inherits the higher classification of the track and restricted zone (high-water mark)
        ClassificationLevel effectiveClassification =
                (event.classification().rank() >= zone.classification().rank())
                        ? event.classification()
                        : zone.classification();

        List<String> effectiveReleasable =
                (event.classification().rank() >= zone.classification().rank())
                        ? event.releasableTo()
                        : zone.releasableTo();

        Map<String, Object> details = new LinkedHashMap<>();
        details.put("zoneName", zone.name());
        details.put("zoneType", zone.zoneType());
        details.put("altitudeMeters", event.altitudeMeters());
        details.put("speedKnots", event.speedKnots());
        if (dwellMs > 0L) {
            details.put("dwellDurationMs", dwellMs);
        }

        out.collect(new GeofenceAlertEvent(
                UUID.randomUUID().toString(),
                event.trackId(),
                zone.zoneId(),
                zone.zoneCode(),
                alertType,
                severity,
                effectiveClassification,
                effectiveReleasable,
                event.longitude(),
                event.latitude(),
                Instant.ofEpochMilli(nowMs).toString(),
                latencyMs,
                details
        ));
    }

    private record IndexedZone(RestrictedZoneDefinition definition, Geometry geometry) {
    }
}
