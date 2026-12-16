package com.aegisc2.stream.sinks;

import com.aegisc2.stream.model.GeofenceAlertEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Serializes GeofenceAlertEvent messages to alerts.geofence.violation keyed by trackId
 * matching the canonical GeoJSON violationPoint schema in ARCHITECTURE.md Section 5.2.
 */
public class GeofenceAlertSerializationSchema implements KafkaRecordSerializationSchema<GeofenceAlertEvent> {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final String topic;

    public GeofenceAlertSerializationSchema(String topic) {
        this.topic = topic;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(
            GeofenceAlertEvent alert,
            KafkaSinkContext context,
            Long timestamp
    ) {
        try {
            Map<String, Object> wire = new LinkedHashMap<>();
            wire.put("alertId", alert.alertId());
            wire.put("trackId", alert.trackId());
            wire.put("zoneId", alert.zoneId());
            wire.put("zoneCode", alert.zoneCode());
            wire.put("alertType", alert.alertType());
            wire.put("severity", alert.severity());
            wire.put("classification", alert.classification().name());
            wire.put("releasableTo", alert.releasableTo());
            wire.put("violationPoint", Map.of(
                    "type", "Point",
                    "coordinates", List.of(alert.violationLon(), alert.violationLat())
            ));
            wire.put("detectedAt", alert.detectedAtIso());
            wire.put("latencyMs", alert.latencyMs());
            wire.put("details", alert.details());

            byte[] keyBytes = alert.trackId().getBytes(StandardCharsets.UTF_8);
            byte[] valBytes = MAPPER.writeValueAsBytes(wire);
            return new ProducerRecord<>(topic, null, timestamp, keyBytes, valBytes);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to serialize GeofenceAlertEvent for " + alert.trackId(), ex);
        }
    }
}
