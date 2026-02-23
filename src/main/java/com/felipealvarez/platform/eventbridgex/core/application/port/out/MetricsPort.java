package com.felipealvarez.platform.eventbridgex.core.application.port.out;

public interface MetricsPort {

    void incrementConsumed();

    void recordProcessed(int durationMs);

    void recordDuplicate(int durationMs);

    void recordRetried(int durationMs, String reasonCode, int nextAttempt);

    void recordDlq(int durationMs, String reasonCode);
}
