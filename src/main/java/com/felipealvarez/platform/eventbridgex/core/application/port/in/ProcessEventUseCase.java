package com.felipealvarez.platform.eventbridgex.core.application.port.in;

import com.felipealvarez.platform.eventbridgex.core.application.model.ProcessingDecision;
import com.felipealvarez.platform.eventbridgex.processing.EventEnvelope;
import com.felipealvarez.platform.eventbridgex.processing.ProcessingContext;

public interface ProcessEventUseCase {

    ProcessingDecision process(EventEnvelope envelope, ProcessingContext context, long startedAtNanos);

    ProcessingDecision handleFailure(ProcessingContext context, Throwable throwable, long startedAtNanos);
}
