package com.felipealvarez.platform.eventbridgex.observability;

import com.felipealvarez.platform.eventbridgex.core.application.port.out.MetricsPort;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import org.springframework.stereotype.Component;

@Component
public class EventProcessingMetrics implements MetricsPort {

    private final Counter consumedCounter;
    private final Counter processedCounter;
    private final Counter duplicateCounter;
    private final MeterRegistry meterRegistry;
    private final Timer processingLatency;

    public EventProcessingMetrics(MeterRegistry meterRegistry) {
        this.meterRegistry = meterRegistry;
        this.consumedCounter = Counter.builder("events_consumed_total").register(meterRegistry);
        this.processedCounter = Counter.builder("events_processed_total").register(meterRegistry);
        this.duplicateCounter = Counter.builder("events_duplicate_total").register(meterRegistry);
        this.processingLatency = Timer.builder("event_processing_latency_ms")
            .description("Event processing latency")
            .register(meterRegistry);
    }

    @Override
    public void incrementConsumed() {
        consumedCounter.increment();
    }

    @Override
    public void recordProcessed(int durationMs) {
        processedCounter.increment();
        processingLatency.record(Duration.ofMillis(durationMs));
    }

    @Override
    public void recordDuplicate(int durationMs) {
        duplicateCounter.increment();
        processingLatency.record(Duration.ofMillis(durationMs));
    }

    @Override
    public void recordRetried(int durationMs, String reasonCode, int nextAttempt) {
        meterRegistry.counter(
            "events_retried_total",
            "reason", sanitize(reasonCode),
            "attempt", String.valueOf(Math.max(1, nextAttempt))
        ).increment();
        processingLatency.record(Duration.ofMillis(durationMs));
    }

    @Override
    public void recordDlq(int durationMs, String reasonCode) {
        meterRegistry.counter("events_dlq_total", "reason", sanitize(reasonCode)).increment();
        processingLatency.record(Duration.ofMillis(durationMs));
    }

    private String sanitize(String value) {
        if (value == null || value.isBlank()) {
            return "UNKNOWN";
        }
        return value;
    }
}
