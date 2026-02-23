package com.felipealvarez.platform.eventbridgex.kafka;

public final class EventHeaders {

    public static final String CORRELATION_ID = "x-correlation-id";
    public static final String EVENT_ID = "x-event-id";
    public static final String ATTEMPT = "x-attempt";
    public static final String REASON = "x-reason";
    public static final String NOT_BEFORE_EPOCH_MS = "x-not-before-epoch-ms";

    private EventHeaders() {
    }
}
