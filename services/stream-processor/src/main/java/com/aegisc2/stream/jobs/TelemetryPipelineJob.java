package com.aegisc2.stream.jobs;

import com.aegisc2.stream.model.DlqRecord;
import com.aegisc2.stream.model.GeofenceAlertEvent;
import com.aegisc2.stream.model.NormalizedTrackEvent;
import com.aegisc2.stream.model.RawTelemetryInput;
import com.aegisc2.stream.model.RestrictedZoneDefinition;
import com.aegisc2.stream.model.TrackWindowSummary;
import com.aegisc2.stream.operators.GeofenceBroadcastProcessFunction;
import com.aegisc2.stream.operators.KinematicAnomalyWindowFunction;
import com.aegisc2.stream.operators.TelemetryValidationProcessFunction;
import com.aegisc2.stream.operators.TrackTumblingSummaryFunction;
import com.aegisc2.stream.sinks.DlqKafkaSerializationSchema;
import com.aegisc2.stream.sinks.GeofenceAlertSerializationSchema;
import com.aegisc2.stream.sinks.NormalizedTrackSerializationSchema;
import com.aegisc2.stream.sinks.RawTelemetryDeserializationSchema;
import com.aegisc2.stream.sinks.RestrictedZoneDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;

/**
 * AegisC2 Apache Flink Real-Time Streaming Topology (ARCHITECTURE.md Section 2.2):
 * 1. Consumes telemetry.raw.adsb & telemetry.raw.ais
 * 2. Validates syntax, WGS84 bounds, AIS NMEA checksums & STANAG 4778 signatures -> DLQ side output
 * 3. Emits verified tracks to telemetry.normalized
 * 4. Runs 10s Tumbling Event-Time Windows (COP smoothing)
 * 5. Runs 60s/10s Sliding Event-Time Windows (kinematic speed/altitude spoofing detection)
 * 6. Runs Broadcast State JTS STRtree spatial geofence evaluation -> alerts.geofence.violation
 */
public final class TelemetryPipelineJob {

    private static final Logger LOG = LoggerFactory.getLogger(TelemetryPipelineJob.class);

    public static final String TOPIC_RAW_ADSB = "telemetry.raw.adsb";
    public static final String TOPIC_RAW_AIS = "telemetry.raw.ais";
    public static final String TOPIC_NORMALIZED = "telemetry.normalized";
    public static final String TOPIC_ALERTS = "alerts.geofence.violation";
    public static final String TOPIC_DLQ = "dlq.telemetry.invalid";
    public static final String TOPIC_GEOFENCE_CONTROL = "control.geofence.updates";

    private TelemetryPipelineJob() {
    }

    public static void main(String[] args) throws Exception {
        String bootstrapServers = envOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
        String stanagHmacSecret = envOrDefault(
                "STANAG_HMAC_SECRET",
                "aegisc2-dev-stanag4778-hmac-signing-key-2026-change-in-prod"
        );
        String checkpointUri = envOrDefault(
                "FLINK_CHECKPOINT_URI",
                "s3a://aegisc2-lakehouse/flink-checkpoints"
        );

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000L, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointStorage(checkpointUri);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(2_000L);
        env.getCheckpointConfig().setCheckpointTimeout(60_000L);

        KafkaSource<RawTelemetryInput> rawTelemetrySource = KafkaSource.<RawTelemetryInput>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(List.of(TOPIC_RAW_ADSB, TOPIC_RAW_AIS))
                .setGroupId("aegisc2-flink-telemetry")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(new RawTelemetryDeserializationSchema())
                .build();

        KafkaSource<RestrictedZoneDefinition> geofenceControlSource = KafkaSource.<RestrictedZoneDefinition>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(TOPIC_GEOFENCE_CONTROL)
                .setGroupId("aegisc2-flink-geofence-control")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new RestrictedZoneDeserializationSchema())
                .build();

        DataStream<RawTelemetryInput> rawStream = env.fromSource(
                rawTelemetrySource,
                WatermarkStrategy.noWatermarks(),
                "kafka-raw-telemetry-source"
        );

        // Stage 1: Validation & STANAG 4778 Binding Verification + DLQ Side Output
        SingleOutputStreamOperator<NormalizedTrackEvent> validatedStream = rawStream
                .process(new TelemetryValidationProcessFunction(stanagHmacSecret))
                .name("stanag4778-and-schema-validator")
                .uid("stanag4778-and-schema-validator");

        DataStream<DlqRecord> dlqStream = validatedStream
                .getSideOutput(TelemetryValidationProcessFunction.DLQ_OUTPUT_TAG);

        // Stage 2: Event-Time Watermarking (5s bounded out-of-orderness, 15s idleness)
        DataStream<NormalizedTrackEvent> timestampedTracks = validatedStream
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<NormalizedTrackEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                                .withTimestampAssigner((event, ts) -> event.eventTimeEpochMs())
                                .withIdleness(Duration.ofSeconds(15))
                )
                .name("event-time-watermarks");

        // Stage 3: 10s Tumbling Event-Time Window (COP downsampling/summary)
        DataStream<TrackWindowSummary> tumblingSummaries = timestampedTracks
                .keyBy(NormalizedTrackEvent::trackId)
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
                .process(new TrackTumblingSummaryFunction())
                .name("tumbling-10s-track-summary")
                .uid("tumbling-10s-track-summary");

        tumblingSummaries
                .map(summary -> {
                    LOG.debug("Window summary: track={} samples={} avgSpeed={}kt",
                            summary.trackId(), summary.sampleCount(), summary.avgSpeedKnots());
                    return summary;
                })
                .name("summary-metrics-tap");

        // Stage 4: 60s Sliding Event-Time Window (10s slide) Kinematic Anomaly Detection
        DataStream<GeofenceAlertEvent> anomalyAlerts = timestampedTracks
                .keyBy(NormalizedTrackEvent::trackId)
                .window(SlidingEventTimeWindows.of(Duration.ofSeconds(60), Duration.ofSeconds(10)))
                .process(new KinematicAnomalyWindowFunction())
                .name("sliding-60s-kinematic-anomaly-detector")
                .uid("sliding-60s-kinematic-anomaly-detector");

        // Stage 5: Broadcast State JTS STRtree Real-Time Geofence Evaluator
        BroadcastStream<RestrictedZoneDefinition> broadcastGeofences = env
                .fromSource(geofenceControlSource, WatermarkStrategy.noWatermarks(), "kafka-geofence-control-source")
                .broadcast(GeofenceBroadcastProcessFunction.GEOFENCE_BROADCAST_DESC);

        DataStream<GeofenceAlertEvent> geofenceAlerts = timestampedTracks
                .keyBy(NormalizedTrackEvent::trackId)
                .connect(broadcastGeofences)
                .process(new GeofenceBroadcastProcessFunction())
                .name("broadcast-state-geofence-evaluator")
                .uid("broadcast-state-geofence-evaluator");

        // Stage 6: Kafka Sinks
        KafkaSink<NormalizedTrackEvent> normalizedSink = KafkaSink.<NormalizedTrackEvent>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(new NormalizedTrackSerializationSchema(TOPIC_NORMALIZED))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        KafkaSink<GeofenceAlertEvent> alertSink = KafkaSink.<GeofenceAlertEvent>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(new GeofenceAlertSerializationSchema(TOPIC_ALERTS))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        KafkaSink<DlqRecord> dlqSink = KafkaSink.<DlqRecord>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(new DlqKafkaSerializationSchema(TOPIC_DLQ))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

        timestampedTracks.sinkTo(normalizedSink).name("kafka-normalized-sink");
        geofenceAlerts.union(anomalyAlerts).sinkTo(alertSink).name("kafka-alerts-sink");
        dlqStream.sinkTo(dlqSink).name("kafka-dlq-sink");

        LOG.info("Starting AegisC2 Flink TelemetryPipelineJob against Kafka {}", bootstrapServers);
        env.execute("AegisC2 Real-Time Telemetry & Geofence Pipeline");
    }

    private static String envOrDefault(String key, String fallback) {
        String value = System.getenv(key);
        return (value != null && !value.isBlank()) ? value : fallback;
    }
}
