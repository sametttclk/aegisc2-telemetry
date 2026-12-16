package com.aegisc2.stream.sinks;

import com.aegisc2.stream.model.DlqRecord;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.nio.charset.StandardCharsets;

/**
 * Serializes DLQ records to dlq.telemetry.invalid with canonical diagnostic headers
 * (x-dlq-reason, x-dlq-stage, x-original-topic, x-failed-at) per ARCHITECTURE.md Section 2.2.
 */
public class DlqKafkaSerializationSchema implements KafkaRecordSerializationSchema<DlqRecord> {

    private final String topic;

    public DlqKafkaSerializationSchema(String topic) {
        this.topic = topic;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(
            DlqRecord element,
            KafkaSinkContext context,
            Long timestamp
    ) {
        byte[] keyBytes = (element.sourceKey() != null ? element.sourceKey() : "unknown")
                .getBytes(StandardCharsets.UTF_8);
        byte[] valBytes = (element.rawPayload() != null ? element.rawPayload() : "")
                .getBytes(StandardCharsets.UTF_8);

        RecordHeaders headers = new RecordHeaders();
        headers.add("x-dlq-reason", element.reason().getBytes(StandardCharsets.UTF_8));
        headers.add("x-dlq-stage", element.stage().getBytes(StandardCharsets.UTF_8));
        headers.add("x-original-topic", element.originalTopic().getBytes(StandardCharsets.UTF_8));
        headers.add("x-failed-at", element.failedAtIso().getBytes(StandardCharsets.UTF_8));

        return new ProducerRecord<>(topic, null, timestamp, keyBytes, valBytes, headers);
    }
}
