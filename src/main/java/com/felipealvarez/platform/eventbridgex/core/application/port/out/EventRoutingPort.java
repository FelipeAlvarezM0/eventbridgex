package com.felipealvarez.platform.eventbridgex.core.application.port.out;

import com.felipealvarez.platform.eventbridgex.processing.ProcessingContext;

public interface EventRoutingPort {

    void publishRetry(ProcessingContext context, String reasonCode, int nextAttempt, long notBeforeEpochMs);

    void publishDlq(ProcessingContext context, String reasonCode);
}
