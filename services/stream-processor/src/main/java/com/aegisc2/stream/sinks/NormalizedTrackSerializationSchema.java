package com.aegisc2.stream.sinks;

import com.aegisc2.stream.model.NormalizedTrackEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;

/** Serializes verified NormalizedTrackEvent messages to telemetry.normalized keyed by trackId. */
public class NormalizedTrackSerializationSchema implements KafkaRecordSerializationSchema<NormalizedTrackEvent> {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final String topic;

    public NormalizedTrackSerializationSchema(String topic) {
        this.topic = topic;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(
            NormalizedTrackEvent element,
            KafkaSinkContext context,
            Long timestamp
    ) {
        try {
            byte[] keyBytes = element.trackId().getBytes(StandardCharsets.UTF_8);
            byte[] valBytes = MAPPER.writeValueAsBytes(element);
            return new ProducerRecord<>(topic, null, timestamp, keyBytes, valBytes);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to serialize NormalizedTrackEvent for " + element.trackId(), ex);
        }
    }
}
