package com.felipealvarez.platform.eventbridgex.processing;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.felipealvarez.platform.eventbridgex.processing.classifier.NonRetryableProcessingException;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import java.util.Set;
import java.util.stream.Collectors;
import org.springframework.stereotype.Component;

@Component
public class EventEnvelopeParser {

    private final ObjectMapper objectMapper;
    private final Validator validator;

    public EventEnvelopeParser(ObjectMapper objectMapper, Validator validator) {
        this.objectMapper = objectMapper;
        this.validator = validator;
    }

    public EventEnvelope parseAndValidate(String rawPayload) {
        EventEnvelope envelope;
        try {
            envelope = objectMapper.readValue(rawPayload, EventEnvelope.class);
        } catch (JsonProcessingException exception) {
            throw new NonRetryableProcessingException("Malformed JSON payload", "MALFORMED_JSON", exception);
        }

        Set<ConstraintViolation<EventEnvelope>> violations = validator.validate(envelope);
        if (!violations.isEmpty()) {
            String message = violations
                .stream()
                .map(violation -> violation.getPropertyPath() + " " + violation.getMessage())
                .collect(Collectors.joining("; "));
            throw new NonRetryableProcessingException(message, "INVALID_EVENT");
        }

        return envelope;
    }
}
