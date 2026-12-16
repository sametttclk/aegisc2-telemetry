package com.aegisc2.stream.operators;

import com.aegisc2.stream.model.ClassificationLevel;
import com.aegisc2.stream.model.DlqRecord;
import com.aegisc2.stream.model.NormalizedTrackEvent;
import com.aegisc2.stream.model.RawTelemetryInput;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Validates raw ADS-B / AIS JSON syntax, WGS84 bounds, NMEA checksums, and STANAG 4778
 * cryptographic bindings. Invalid or tampered records are diverted via DLQ side output.
 */
public class TelemetryValidationProcessFunction
        extends ProcessFunction<RawTelemetryInput, NormalizedTrackEvent> {

    public static final OutputTag<DlqRecord> DLQ_OUTPUT_TAG =
            new OutputTag<>("dlq-telemetry-invalid", TypeInformation.of(DlqRecord.class));

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final StanagBindingVerifier bindingVerifier;

    public TelemetryValidationProcessFunction(String stanagHmacSecret) {
        this.bindingVerifier = new StanagBindingVerifier(stanagHmacSecret);
    }

    @Override
    public void processElement(
            RawTelemetryInput input,
            Context ctx,
            Collector<NormalizedTrackEvent> out
    ) {
        String raw = input.rawPayload();
        String key = input.key() != null ? input.key() : "unknown";
        String topic = input.topic() != null ? input.topic() : "unknown";

        if (raw == null || raw.isBlank()) {
            emitDlq(ctx, key, topic, DlqRecord.REASON_SCHEMA_VIOLATION, "PARSE", "");
            return;
        }

        JsonNode root;
        try {
            root = MAPPER.readTree(raw);
        } catch (Exception ex) {
            emitDlq(ctx, key, topic, DlqRecord.REASON_SCHEMA_VIOLATION, "PARSE", raw);
            return;
        }

        if (!root.isObject()
                || !root.has("payload") || !root.get("payload").isObject()
                || !root.has("confidentialityLabel") || !root.get("confidentialityLabel").isObject()
                || !root.has("bindingInformation") || !root.get("bindingInformation").isObject()) {
            emitDlq(ctx, key, topic, DlqRecord.REASON_SCHEMA_VIOLATION, "SCHEMA_CHECK", raw);
            return;
        }

        JsonNode payload = root.get("payload");
        JsonNode label = root.get("confidentialityLabel");
        JsonNode binding = root.get("bindingInformation");

        if (!hasRequiredPayloadFields(payload)) {
            emitDlq(ctx, key, topic, DlqRecord.REASON_SCHEMA_VIOLATION, "PAYLOAD_CHECK", raw);
            return;
        }

        double lat = payload.get("latitude").asDouble();
        double lon = payload.get("longitude").asDouble();
        double alt = payload.get("altitudeMeters").asDouble();
        double speed = payload.get("speedKnots").asDouble();
        double heading = payload.get("headingDegrees").asDouble();

        if (Double.isNaN(lat) || Double.isNaN(lon)
                || lat < -90.0 || lat > 90.0
                || lon < -180.0 || lon > 180.0
                || speed < 0.0
                || heading < 0.0 || heading >= 360.0) {
            emitDlq(ctx, key, topic, DlqRecord.REASON_COORDINATE_OUT_OF_RANGE, "BOUNDS_CHECK", raw);
            return;
        }

        JsonNode rawNmeaNode = payload.get("rawNmea");
        if (rawNmeaNode != null && !rawNmeaNode.isNull()) {
            String nmea = rawNmeaNode.asText();
            if (!NmeaChecksumValidator.isValid(nmea)) {
                emitDlq(ctx, key, topic, DlqRecord.REASON_MALFORMED_NMEA, "NMEA_CHECK", raw);
                return;
            }
        }

        if (!bindingVerifier.verify(root)) {
            emitDlq(ctx, key, topic, DlqRecord.REASON_STANAG_SIGNATURE_INVALID, "STANAG_VERIFY", raw);
            return;
        }

        ClassificationLevel classification;
        try {
            classification = ClassificationLevel.valueOf(label.get("classification").asText());
        } catch (Exception ex) {
            emitDlq(ctx, key, topic, DlqRecord.REASON_SCHEMA_VIOLATION, "CLASSIFICATION_PARSE", raw);
            return;
        }

        long eventTimeMs;
        String eventTimeIso = payload.get("eventTime").asText();
        try {
            eventTimeMs = Instant.parse(eventTimeIso).toEpochMilli();
        } catch (Exception ex) {
            emitDlq(ctx, key, topic, DlqRecord.REASON_SCHEMA_VIOLATION, "TIMESTAMP_PARSE", raw);
            return;
        }

        List<String> releasableTo = extractReleasableTo(label);
        String callsign = (payload.has("callsign") && !payload.get("callsign").isNull())
                ? payload.get("callsign").asText()
                : null;

        out.collect(new NormalizedTrackEvent(
                payload.get("trackId").asText(),
                payload.get("domain").asText(),
                payload.get("platformIdentifier").asText(),
                callsign,
                lat,
                lon,
                alt,
                speed,
                heading,
                eventTimeMs,
                eventTimeIso,
                input.ingestedAtEpochMs(),
                classification,
                releasableTo,
                binding.get("signature").asText(),
                raw
        ));
    }

    private static boolean hasRequiredPayloadFields(JsonNode p) {
        return p.hasNonNull("trackId")
                && p.hasNonNull("domain")
                && p.hasNonNull("platformIdentifier")
                && p.has("latitude") && p.get("latitude").isNumber()
                && p.has("longitude") && p.get("longitude").isNumber()
                && p.has("altitudeMeters") && p.get("altitudeMeters").isNumber()
                && p.has("speedKnots") && p.get("speedKnots").isNumber()
                && p.has("headingDegrees") && p.get("headingDegrees").isNumber()
                && p.hasNonNull("eventTime");
    }

    private static List<String> extractReleasableTo(JsonNode label) {
        List<String> groups = new ArrayList<>();
        JsonNode categories = label.get("categories");
        if (categories != null && categories.isArray()) {
            for (JsonNode cat : categories) {
                if ("RELEASABLE_TO".equals(cat.path("tagName").asText())) {
                    JsonNode values = cat.get("values");
                    if (values != null && values.isArray()) {
                        for (JsonNode val : values) {
                            if (val.isTextual()) {
                                groups.add(val.asText());
                            }
                        }
                    }
                }
            }
        }
        return groups.isEmpty() ? List.of("PUBLIC") : List.copyOf(groups);
    }

    private static void emitDlq(
            Context ctx,
            String key,
            String topic,
            String reason,
            String stage,
            String rawPayload
    ) {
        ctx.output(DLQ_OUTPUT_TAG, new DlqRecord(
                key,
                topic,
                reason,
                stage,
                Instant.now().toString(),
                rawPayload
        ));
    }
}
