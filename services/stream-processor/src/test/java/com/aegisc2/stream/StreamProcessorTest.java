package com.aegisc2.stream;

import com.aegisc2.stream.model.ClassificationLevel;
import com.aegisc2.stream.model.DlqRecord;
import com.aegisc2.stream.model.GeofenceAlertEvent;
import com.aegisc2.stream.model.NormalizedTrackEvent;
import com.aegisc2.stream.model.RawTelemetryInput;
import com.aegisc2.stream.model.RestrictedZoneDefinition;
import com.aegisc2.stream.model.TrackWindowSummary;
import com.aegisc2.stream.operators.GeofenceBroadcastProcessFunction;
import com.aegisc2.stream.operators.KinematicAnomalyWindowFunction;
import com.aegisc2.stream.operators.NmeaChecksumValidator;
import com.aegisc2.stream.operators.StanagBindingVerifier;
import com.aegisc2.stream.operators.TelemetryValidationProcessFunction;
import com.aegisc2.stream.operators.TrackTumblingSummaryFunction;
import com.aegisc2.stream.sinks.DlqKafkaSerializationSchema;
import com.aegisc2.stream.sinks.GeofenceAlertSerializationSchema;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.streaming.api.operators.co.CoBroadcastWithKeyedOperator;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedBroadcastOperatorTestHarness;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * V-Model Phase 2 Verification Tests covering TC-02, TC-05, TC-06, TC-07, TC-08
 * and Tumbling Window aggregation.
 */
class StreamProcessorTest {

    private static final String TEST_SECRET = "aegisc2-dev-stanag4778-hmac-signing-key-2026-change-in-prod";
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static String buildSignedEnvelope(
            String trackId,
            String domain,
            String platformId,
            double lat,
            double lon,
            double alt,
            double speed,
            double heading,
            String classification,
            String rawNmea
    ) throws Exception {
        StanagBindingVerifier verifier = new StanagBindingVerifier(TEST_SECRET);

        ObjectNode payload = MAPPER.createObjectNode();
        payload.put("trackId", trackId);
        payload.put("domain", domain);
        payload.put("platformIdentifier", platformId);
        payload.put("callsign", "TEST01");
        payload.put("latitude", lat);
        payload.put("longitude", lon);
        payload.put("altitudeMeters", alt);
        payload.put("speedKnots", speed);
        payload.put("headingDegrees", heading);
        payload.put("eventTime", "2026-12-03T08:15:30.100Z");
        if (rawNmea == null) {
            payload.putNull("rawNmea");
        } else {
            payload.put("rawNmea", rawNmea);
        }

        ObjectNode label = MAPPER.createObjectNode();
        label.put("standard", "STANAG-4774");
        label.put("policyIdentifier", "NATO");
        label.put("classification", classification);
        var categories = label.putArray("categories");
        var relCat = categories.addObject();
        relCat.put("tagName", "RELEASABLE_TO");
        relCat.putArray("values").add("NATO").add("TUR");
        label.put("originatorId", "SENSOR-RADAR-AEGEAN-01");
        label.put("creationDateTime", "2026-12-03T08:15:30.120Z");

        String dataDigest = StanagBindingVerifier.sha256Hex(StanagBindingVerifier.canonicalJsonBytes(payload));
        String metaDigest = StanagBindingVerifier.sha256Hex(StanagBindingVerifier.canonicalJsonBytes(label));
        String sig = verifier.computeSignature(label, payload);

        ObjectNode binding = MAPPER.createObjectNode();
        binding.put("standard", "STANAG-4778");
        binding.put("bindingAlgorithm", "HMAC-SHA256");
        binding.put("dataDigestAlgorithm", "SHA-256");
        binding.put("dataDigest", dataDigest);
        binding.put("metadataDigest", metaDigest);
        binding.put("signature", sig);
        binding.put("keyId", "aegis-hmac-key-2026-v1");

        ObjectNode root = MAPPER.createObjectNode();
        root.put("schemaVersion", "1.0");
        root.set("bindingInformation", binding);
        root.set("confidentialityLabel", label);
        root.set("payload", payload);
        return MAPPER.writeValueAsString(root);
    }

    @Test
    void tc02_stanagDowngradeAndPayloadTamperRouteToDlq() throws Exception {
        try (OneInputStreamOperatorTestHarness<RawTelemetryInput, NormalizedTrackEvent> harness =
                     ProcessFunctionTestHarnesses.forProcessFunction(
                             new TelemetryValidationProcessFunction(TEST_SECRET))) {

            String valid = buildSignedEnvelope(
                    "ADSB:4BA9C2", "AIR", "4BA9C2",
                    38.4237, 27.1428, 9144.0, 445.2, 268.5,
                    "NATO_SECRET", null
            );

            // Classification downgrade tamper: NATO_SECRET -> UNCLASSIFIED
            ObjectNode downgraded = (ObjectNode) MAPPER.readTree(valid);
            ((ObjectNode) downgraded.get("confidentialityLabel")).put("classification", "UNCLASSIFIED");

            // Coordinate tamper: +0.01 deg
            ObjectNode coordTampered = (ObjectNode) MAPPER.readTree(valid);
            ((ObjectNode) coordTampered.get("payload")).put("latitude", 38.4337);

            long now = System.currentTimeMillis();
            harness.processElement(new RawTelemetryInput("telemetry.raw.adsb", "4BA9C2", downgraded.toString(), now), now);
            harness.processElement(new RawTelemetryInput("telemetry.raw.adsb", "4BA9C2", coordTampered.toString(), now), now);
            harness.processElement(new RawTelemetryInput("telemetry.raw.adsb", "4BA9C2", valid, now), now);

            List<NormalizedTrackEvent> validOut = harness.extractOutputValues();
            assertEquals(1, validOut.size());
            assertEquals(ClassificationLevel.NATO_SECRET, validOut.get(0).classification());

            Queue<StreamRecord<DlqRecord>> dlq = harness.getSideOutput(TelemetryValidationProcessFunction.DLQ_OUTPUT_TAG);
            assertNotNull(dlq);
            assertEquals(2, dlq.size());
            for (StreamRecord<DlqRecord> rec : dlq) {
                assertEquals(DlqRecord.REASON_STANAG_SIGNATURE_INVALID, rec.getValue().reason());
            }
        }
    }

    @Test
    void tc07_malformedNmeaBrokenJsonAndOutOfRangeCoordsRouteToDlqWithHeaders() throws Exception {
        try (OneInputStreamOperatorTestHarness<RawTelemetryInput, NormalizedTrackEvent> harness =
                     ProcessFunctionTestHarnesses.forProcessFunction(
                             new TelemetryValidationProcessFunction(TEST_SECRET))) {

            long now = System.currentTimeMillis();

            // 1. Malformed NMEA checksum (*FF)
            String badNmea = buildSignedEnvelope(
                    "AIS:271044812", "MARITIME", "271044812",
                    38.5102, 26.8214, 0.0, 22.5, 42.0,
                    "NATO_CONFIDENTIAL",
                    "!AIVDM,1,1,,B,13u?etPv2;0n:dDPwUM1U1Cb069D,0*FF"
            );
            // 2. Truncated JSON
            String brokenJson = "{\"payload\": {\"latitude\": 99.5";
            // 3. Out-of-range WGS84 latitude (124.0)
            String badCoords = buildSignedEnvelope(
                    "ADSB:4BA110", "AIR", "4BA110",
                    124.0, 27.1428, 8500.0, 420.0, 265.0,
                    "UNCLASSIFIED", null
            );
            // 4. Subsequent valid record
            String goodAdsb = buildSignedEnvelope(
                    "ADSB:4BA110", "AIR", "4BA110",
                    38.4237, 27.1428, 8500.0, 420.0, 265.0,
                    "UNCLASSIFIED", null
            );

            harness.processElement(new RawTelemetryInput("telemetry.raw.ais", "271044812", badNmea, now), now);
            harness.processElement(new RawTelemetryInput("telemetry.raw.adsb", "DEAD00", brokenJson, now), now);
            harness.processElement(new RawTelemetryInput("telemetry.raw.adsb", "4BA110", badCoords, now), now);
            harness.processElement(new RawTelemetryInput("telemetry.raw.adsb", "4BA110", goodAdsb, now), now);

            assertEquals(1, harness.extractOutputValues().size());

            Queue<StreamRecord<DlqRecord>> dlq = harness.getSideOutput(TelemetryValidationProcessFunction.DLQ_OUTPUT_TAG);
            assertNotNull(dlq);
            assertEquals(3, dlq.size());

            List<DlqRecord> dlqList = dlq.stream().map(StreamRecord::getValue).toList();
            assertEquals(DlqRecord.REASON_MALFORMED_NMEA, dlqList.get(0).reason());
            assertEquals(DlqRecord.REASON_SCHEMA_VIOLATION, dlqList.get(1).reason());
            assertEquals(DlqRecord.REASON_COORDINATE_OUT_OF_RANGE, dlqList.get(2).reason());

            // Verify Kafka DLQ serializer attaches exact canonical headers
            DlqKafkaSerializationSchema serializer = new DlqKafkaSerializationSchema("dlq.telemetry.invalid");
            ProducerRecord<byte[], byte[]> kafkaRec = serializer.serialize(dlqList.get(0), null, now);
            assertEquals("MALFORMED_NMEA",
                    new String(kafkaRec.headers().lastHeader("x-dlq-reason").value(), StandardCharsets.UTF_8));
            assertEquals("telemetry.raw.ais",
                    new String(kafkaRec.headers().lastHeader("x-original-topic").value(), StandardCharsets.UTF_8));
        }
    }

    @Test
    void tc05_and_tc06_broadcastStateGeofenceEntryLatencyDwellAnd3dAltitudeBand() throws Exception {
        GeofenceBroadcastProcessFunction fn = new GeofenceBroadcastProcessFunction(60_000L);
        CoBroadcastWithKeyedOperator<String, NormalizedTrackEvent, RestrictedZoneDefinition, GeofenceAlertEvent> op =
                new CoBroadcastWithKeyedOperator<>(fn, List.of(GeofenceBroadcastProcessFunction.GEOFENCE_BROADCAST_DESC));

        try (KeyedBroadcastOperatorTestHarness<String, NormalizedTrackEvent, RestrictedZoneDefinition, GeofenceAlertEvent> harness =
                     new KeyedBroadcastOperatorTestHarness<>(
                             op,
                             NormalizedTrackEvent::trackId,
                             BasicTypeInfo.STRING_TYPE_INFO,
                             1, 1, 0)) {
            harness.open();

            // Broadcast MEZ-AEGEAN-04 (lon 26.60..27.05, lat 38.30..38.70, alt 0..500m)
            RestrictedZoneDefinition mez = new RestrictedZoneDefinition(
                    "f47ac10b-58cc-4372-a567-0e02b2c3d479",
                    "MEZ-AEGEAN-04",
                    "Aegean Maritime Exclusion Zone 04",
                    "MARITIME_EXCLUSION",
                    "POLYGON((26.60 38.30, 27.05 38.30, 27.05 38.70, 26.60 38.70, 26.60 38.30))",
                    0.0, 500.0,
                    ClassificationLevel.NATO_CONFIDENTIAL,
                    List.of("NATO", "TUR"),
                    true
            );
            harness.processBroadcastElement(mez, 1_000L);

            long t0 = System.currentTimeMillis();
            // Outside MEZ-AEGEAN-04 -> 0 alerts
            harness.processElement(sampleTrack("AIS:271044812", "MARITIME", 38.10, 26.40, 0.0, 20.0, 10_000L, t0), 10_000L);
            assertEquals(0, harness.extractOutputValues().size());

            // Enter MEZ-AEGEAN-04 -> exactly 1 GEOFENCE_ENTRY alert with latency < 500ms
            long entryIngested = System.currentTimeMillis();
            harness.processElement(sampleTrack("AIS:271044812", "MARITIME", 38.5102, 26.8214, 0.0, 22.5, 20_000L, entryIngested), 20_000L);
            // Consecutive points inside within 15s -> zero duplicate ENTRY alerts
            harness.processElement(sampleTrack("AIS:271044812", "MARITIME", 38.5200, 26.8300, 0.0, 22.5, 25_000L, entryIngested), 25_000L);
            harness.processElement(sampleTrack("AIS:271044812", "MARITIME", 38.5300, 26.8400, 0.0, 22.5, 35_000L, entryIngested), 35_000L);

            List<GeofenceAlertEvent> alerts = harness.extractOutputValues();
            assertEquals(1, alerts.size());
            GeofenceAlertEvent entryAlert = alerts.get(0);
            assertEquals(GeofenceAlertEvent.TYPE_GEOFENCE_ENTRY, entryAlert.alertType());
            assertEquals("MEZ-AEGEAN-04", entryAlert.zoneCode());
            assertEquals(GeofenceAlertEvent.SEVERITY_CRITICAL, entryAlert.severity());
            assertTrue(entryAlert.latencyMs() < 500L, "Expected latency < 500ms, got " + entryAlert.latencyMs());

            // Verify GeoJSON alert serialization contract
            GeofenceAlertSerializationSchema alertSer = new GeofenceAlertSerializationSchema("alerts.geofence.violation");
            ProducerRecord<byte[], byte[]> alertRec = alertSer.serialize(entryAlert, null, 20_000L);
            JsonNode alertJson = MAPPER.readTree(alertRec.value());
            assertEquals("Point", alertJson.get("violationPoint").get("type").asText());
            assertEquals(26.8214, alertJson.get("violationPoint").get("coordinates").get(0).asDouble(), 1e-4);

            // Sustained dwell >= 60s -> emits exactly 1 GEOFENCE_DWELL
            harness.processElement(sampleTrack("AIS:271044812", "MARITIME", 38.5400, 26.8500, 0.0, 18.0, 85_000L, System.currentTimeMillis()), 85_000L);
            assertEquals(2, harness.extractOutputValues().size());
            assertEquals(GeofenceAlertEvent.TYPE_GEOFENCE_DWELL, harness.extractOutputValues().get(1).alertType());

            // TC-06: Dynamic NFZ creation with altitude ceiling 15,000m (no restart!)
            RestrictedZoneDefinition nfz = new RestrictedZoneDefinition(
                    "c3d4e5f6-3333-4444-8555-666677778888",
                    "NFZ-BLACKSEA-09",
                    "Black Sea Tactical NFZ 09",
                    "NO_FLY_ZONE",
                    "POLYGON((31.0 41.5, 32.0 41.5, 32.0 42.5, 31.0 42.5, 31.0 41.5))",
                    0.0, 15_000.0,
                    ClassificationLevel.NATO_SECRET,
                    List.of("NATO", "TUR"),
                    true
            );
            harness.processBroadcastElement(nfz, 90_000L);

            // Track at 5,000m inside NFZ -> triggers alert
            harness.processElement(sampleTrack("ADSB:4BA777", "AIR", 42.0, 31.5, 5_000.0, 410.0, 91_000L, System.currentTimeMillis()), 91_000L);
            assertEquals(3, harness.extractOutputValues().size());
            assertEquals("NFZ-BLACKSEA-09", harness.extractOutputValues().get(2).zoneCode());

            // Track at 18,000m above ceiling -> NO alert
            harness.processElement(sampleTrack("ADSB:4BA778", "AIR", 42.0, 31.5, 18_000.0, 450.0, 92_000L, System.currentTimeMillis()), 92_000L);
            assertEquals(3, harness.extractOutputValues().size());
        }
    }

    @Test
    void tc08_slidingWindowDetectsMaritimeSpoofingAndAirborneAltitudeAnomaly() {
        KinematicAnomalyWindowFunction fn = new KinematicAnomalyWindowFunction();
        TimeWindow win = new TimeWindow(0L, 60_000L);
        KinematicAnomalyWindowFunction.Context ctx = fn.new Context() {
            @Override public TimeWindow window() { return win; }
            @Override public long currentProcessingTime() { return 60_000L; }
            @Override public long currentWatermark() { return 60_000L; }
            @Override public org.apache.flink.api.common.state.KeyedStateStore windowState() { return null; }
            @Override public org.apache.flink.api.common.state.KeyedStateStore globalState() { return null; }
            @Override public <X> void output(org.apache.flink.util.OutputTag<X> outputTag, X value) {}
        };

        long now = System.currentTimeMillis();

        // 1. Nominal vessel at 14 knots -> 0 alerts
        List<GeofenceAlertEvent> nominalOut = new ArrayList<>();
        fn.process("AIS:271000101", ctx, List.of(
                sampleTrack("AIS:271000101", "MARITIME", 37.6500, 26.1500, 0.0, 14.0, 10_000L, now),
                sampleTrack("AIS:271000101", "MARITIME", 37.6506, 26.1500, 0.0, 14.0, 20_000L, now)
        ), collectorOf(nominalOut));
        assertTrue(nominalOut.isEmpty());

        // 2. Spoofed vessel jumping 2.5 nm in 10 seconds -> SPOOFING_SUSPECTED
        List<GeofenceAlertEvent> spoofOut = new ArrayList<>();
        fn.process("AIS:271000999", ctx, List.of(
                sampleTrack("AIS:271000999", "MARITIME", 38.0000, 26.0000, 0.0, 12.0, 10_000L, now),
                sampleTrack("AIS:271000999", "MARITIME", 38.0420, 26.0000, 0.0, 68.0, 20_000L, now)
        ), collectorOf(spoofOut));
        assertEquals(1, spoofOut.size());
        assertEquals(GeofenceAlertEvent.TYPE_SPOOFING_SUSPECTED, spoofOut.get(0).alertType());

        // 3. Aircraft climbing 10,000m in 5 seconds -> ALTITUDE_ANOMALY
        List<GeofenceAlertEvent> altOut = new ArrayList<>();
        fn.process("ADSB:4BA555", ctx, List.of(
                sampleTrack("ADSB:4BA555", "AIR", 38.4000, 27.1000, 2_000.0, 420.0, 10_000L, now),
                sampleTrack("ADSB:4BA555", "AIR", 38.4050, 27.1000, 12_000.0, 420.0, 15_000L, now)
        ), collectorOf(altOut));
        assertEquals(1, altOut.size());
        assertEquals(GeofenceAlertEvent.TYPE_ALTITUDE_ANOMALY, altOut.get(0).alertType());
    }

    @Test
    void tumbling10sWindowAggregatesTrackSummary() {
        TrackTumblingSummaryFunction fn = new TrackTumblingSummaryFunction();
        TimeWindow win = new TimeWindow(10_000L, 20_000L);
        TrackTumblingSummaryFunction.Context ctx = fn.new Context() {
            @Override public TimeWindow window() { return win; }
            @Override public long currentProcessingTime() { return 20_000L; }
            @Override public long currentWatermark() { return 20_000L; }
            @Override public org.apache.flink.api.common.state.KeyedStateStore windowState() { return null; }
            @Override public org.apache.flink.api.common.state.KeyedStateStore globalState() { return null; }
            @Override public <X> void output(org.apache.flink.util.OutputTag<X> outputTag, X value) {}
        };

        long now = System.currentTimeMillis();
        List<TrackWindowSummary> out = new ArrayList<>();
        fn.process("ADSB:4BA110", ctx, List.of(
                sampleTrack("ADSB:4BA110", "AIR", 38.40, 27.10, 8500.0, 420.0, 11_000L, now),
                sampleTrack("ADSB:4BA110", "AIR", 38.42, 27.14, 8550.0, 440.0, 19_000L, now)
        ), collectorOf(out));

        assertEquals(1, out.size());
        TrackWindowSummary s = out.get(0);
        assertEquals(2, s.sampleCount());
        assertEquals(420.0, s.minSpeedKnots());
        assertEquals(440.0, s.maxSpeedKnots());
        assertEquals(430.0, s.avgSpeedKnots());
        assertEquals(38.42, s.latestLatitude());
    }

    @Test
    void nmeaChecksumValidatorAcceptsValidAndRejectsInvalid() {
        String body = "AIVDM,1,1,,B,13u?etPv2;0n:dDPwUM1U1Cb069D,0";
        int xor = 0;
        for (int i = 0; i < body.length(); i++) {
            xor ^= body.charAt(i);
        }
        String validSentence = "!" + body + "*" + String.format("%02X", xor & 0xFF);
        assertTrue(NmeaChecksumValidator.isValid(validSentence));
        assertFalse(NmeaChecksumValidator.isValid("!" + body + "*FF"));
    }

    @Test
    void crossLanguagePythonSimulatorEnvelopeVerifiesInJavaFlink() throws Exception {
        // Exact JSON envelope signed by services/telemetry-simulator (Python StanagEnvelopeSigner)
        String pythonSignedEnvelope = """
                {"schemaVersion":"1.0","bindingInformation":{"standard":"STANAG-4778","bindingAlgorithm":"HMAC-SHA256","dataDigestAlgorithm":"SHA-256","dataDigest":"fde765a68c12e4a3a0855e8db25bf3ab4c0971f107c47b94739f36a2f45bd505","metadataDigest":"3c95d1d6ebc56b1d8f70e866bb8d953a1fd30d1b615fbf02c4cff32233580959","signature":"eff9f8825ff8375a409fdfbd91b94986dd320617116342cbc3bee055ad75b0e9","keyId":"aegis-hmac-key-2026-v1"},"confidentialityLabel":{"standard":"STANAG-4774","policyIdentifier":"NATO","classification":"NATO_CONFIDENTIAL","categories":[{"tagName":"RELEASABLE_TO","values":["NATO","TUR"]}],"originatorId":"SENSOR-RADAR-AEGEAN-01","creationDateTime":"2026-12-03T08:15:30.100Z","reviewDateTime":"2036-11-30T08:15:30.100Z"},"payload":{"trackId":"AIS:271044812","domain":"MARITIME","platformIdentifier":"271044812","callsign":"MV_KRONOS_7","latitude":38.5102,"longitude":26.8214,"altitudeMeters":0.0,"speedKnots":22.5,"headingDegrees":42.0,"eventTime":"2026-12-03T08:15:30.100Z","rawNmea":"!AIVDM,1,1,,A,142O@k003QQrim@F2BB1a1D00000,0*11"}}""";

        try (OneInputStreamOperatorTestHarness<RawTelemetryInput, NormalizedTrackEvent> harness =
                     ProcessFunctionTestHarnesses.forProcessFunction(
                             new TelemetryValidationProcessFunction(TEST_SECRET))) {
            long now = System.currentTimeMillis();
            harness.processElement(
                    new RawTelemetryInput("telemetry.raw.ais", "271044812", pythonSignedEnvelope, now), now);

            List<NormalizedTrackEvent> out = harness.extractOutputValues();
            assertEquals(1, out.size(), "Python-signed envelope must pass Java Flink STANAG 4778 verification");
            assertEquals("AIS:271044812", out.get(0).trackId());
            assertEquals(ClassificationLevel.NATO_CONFIDENTIAL, out.get(0).classification());
        }
    }

    private static NormalizedTrackEvent sampleTrack(
            String trackId,
            String domain,
            double lat,
            double lon,
            double alt,
            double speed,
            long eventTimeMs,
            long ingestedMs
    ) {
        return new NormalizedTrackEvent(
                trackId,
                domain,
                trackId.substring(trackId.indexOf(':') + 1),
                "CALLSIGN",
                lat,
                lon,
                alt,
                speed,
                90.0,
                eventTimeMs,
                Instant.ofEpochMilli(eventTimeMs).toString(),
                ingestedMs,
                ClassificationLevel.NATO_CONFIDENTIAL,
                List.of("NATO", "TUR"),
                "0".repeat(64),
                "{}"
        );
    }

    private static <T> Collector<T> collectorOf(List<T> target) {
        return new Collector<>() {
            @Override public void collect(T record) { target.add(record); }
            @Override public void close() {}
        };
    }
}
