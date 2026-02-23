package com.felipealvarez.platform.eventbridgex.core.application.port.out;

import com.felipealvarez.platform.eventbridgex.processing.EventEnvelope;
import com.felipealvarez.platform.eventbridgex.processing.ProcessingContext;

public interface BusinessHandlerPort {

    void handle(EventEnvelope envelope, ProcessingContext context);
}
