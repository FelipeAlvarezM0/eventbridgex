package com.felipealvarez.platform.eventbridgex.processing.handler;

import com.felipealvarez.platform.eventbridgex.core.application.port.out.BusinessHandlerPort;
import com.fasterxml.jackson.databind.JsonNode;
import com.felipealvarez.platform.eventbridgex.processing.EventEnvelope;
import com.felipealvarez.platform.eventbridgex.processing.ProcessingContext;
import com.felipealvarez.platform.eventbridgex.processing.classifier.NonRetryableProcessingException;
import com.felipealvarez.platform.eventbridgex.processing.classifier.RetryableProcessingException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.stereotype.Component;

@Component
public class DefaultBusinessEventHandler implements BusinessEventHandler, BusinessHandlerPort {

    private final ConcurrentHashMap<String, AtomicInteger> retryOnceMap = new ConcurrentHashMap<>();

    @Override
    public void handle(EventEnvelope envelope, ProcessingContext context) {
        JsonNode payload = envelope.payload();
        String simulate = payload.path("simulate").asText("");

        if ("NON_RETRYABLE".equalsIgnoreCase(simulate)) {
            throw new NonRetryableProcessingException("Validation/business rule failure", "INVALID_EVENT");
        }

        if ("RETRYABLE_ALWAYS".equalsIgnoreCase(simulate)) {
            throw new RetryableProcessingException("Temporary downstream failure", "DOWNSTREAM_TIMEOUT");
        }

        if ("RETRYABLE_ONCE".equalsIgnoreCase(simulate)) {
            AtomicInteger counter = retryOnceMap.computeIfAbsent(context.eventKey(), key -> new AtomicInteger(0));
            if (counter.getAndIncrement() == 0) {
                throw new RetryableProcessingException("Temporary downstream failure", "DOWNSTREAM_5XX");
            }
        }
    }
}
