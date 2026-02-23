package com.felipealvarez.platform.eventbridgex.core.application.port.out;

import com.felipealvarez.platform.eventbridgex.processing.AttemptStatus;
import com.felipealvarez.platform.eventbridgex.processing.ProcessingContext;

public interface AuditPort {

    void record(
        ProcessingContext context,
        AttemptStatus status,
        String reasonCode,
        String errorMessage,
        int durationMs
    );
}
