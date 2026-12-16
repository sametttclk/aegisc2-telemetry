package com.aegisc2.stream.operators;

import com.aegisc2.stream.model.NormalizedTrackEvent;
import com.aegisc2.stream.model.TrackWindowSummary;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/**
 * 10-second Tumbling Event-Time Window aggregator producing smoothed COP track summaries.
 */
public class TrackTumblingSummaryFunction
        extends ProcessWindowFunction<NormalizedTrackEvent, TrackWindowSummary, String, TimeWindow> {

    @Override
    public void process(
            String trackId,
            Context context,
            Iterable<NormalizedTrackEvent> elements,
            Collector<TrackWindowSummary> out
    ) {
        int count = 0;
        double minSpeed = Double.MAX_VALUE;
        double maxSpeed = Double.NEGATIVE_INFINITY;
        double sumSpeed = 0.0;
        NormalizedTrackEvent latest = null;

        for (NormalizedTrackEvent event : elements) {
            count++;
            minSpeed = Math.min(minSpeed, event.speedKnots());
            maxSpeed = Math.max(maxSpeed, event.speedKnots());
            sumSpeed += event.speedKnots();
            if (latest == null || event.eventTimeEpochMs() >= latest.eventTimeEpochMs()) {
                latest = event;
            }
        }

        if (latest == null) {
            return;
        }

        out.collect(new TrackWindowSummary(
                trackId,
                latest.domain(),
                context.window().getStart(),
                context.window().getEnd(),
                count,
                minSpeed,
                maxSpeed,
                sumSpeed / count,
                latest.latitude(),
                latest.longitude(),
                latest.altitudeMeters(),
                latest.headingDegrees(),
                latest.classification()
        ));
    }
}
