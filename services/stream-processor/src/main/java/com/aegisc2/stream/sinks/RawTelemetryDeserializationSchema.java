package com.aegisc2.stream.sinks;

import com.aegisc2.stream.model.RawTelemetryInput;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.nio.charset.StandardCharsets;

/** Deserializes raw Kafka records while preserving original topic, key, and ingestion timestamp. */
public class RawTelemetryDeserializationSchema implements KafkaRecordDeserializationSchema<RawTelemetryInput> {

    @Override
    public void deserialize(
            ConsumerRecord<byte[], byte[]> record,
            Collector<RawTelemetryInput> out
    ) {
        String key = record.key() != null ? new String(record.key(), StandardCharsets.UTF_8) : "unknown";
        String value = record.value() != null ? new String(record.value(), StandardCharsets.UTF_8) : "";
        out.collect(new RawTelemetryInput(
                record.topic(),
                key,
                value,
                System.currentTimeMillis()
        ));
    }

    @Override
    public TypeInformation<RawTelemetryInput> getProducedType() {
        return TypeInformation.of(RawTelemetryInput.class);
    }
}
