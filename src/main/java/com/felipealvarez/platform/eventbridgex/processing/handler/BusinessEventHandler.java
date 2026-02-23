package com.felipealvarez.platform.eventbridgex.processing.handler;

import com.felipealvarez.platform.eventbridgex.processing.EventEnvelope;
import com.felipealvarez.platform.eventbridgex.processing.ProcessingContext;

public interface BusinessEventHandler {

    void handle(EventEnvelope envelope, ProcessingContext context);
}
