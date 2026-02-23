package com.felipealvarez.platform.eventbridgex.processing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.felipealvarez.platform.eventbridgex.processing.classifier.NonRetryableProcessingException;
import jakarta.validation.Validation;
import org.junit.jupiter.api.Test;

class EventEnvelopeParserTest {

    private final EventEnvelopeParser parser = new EventEnvelopeParser(
        new ObjectMapper().registerModule(new JavaTimeModule()),
        Validation.buildDefaultValidatorFactory().getValidator()
    );

    @Test
    void shouldParseAndValidateValidEnvelope() {
        String payload = """
            {
              "eventId":"evt-1",
              "type":"ORDER_CREATED",
              "subject":"order-123",
              "occurredAt":"2026-02-22T00:00:00Z",
              "tenantId":"acme",
              "payload":{"amount":100}
            }
            """;

        EventEnvelope envelope = parser.parseAndValidate(payload);

        assertThat(envelope.type()).isEqualTo("ORDER_CREATED");
        assertThat(envelope.subject()).isEqualTo("order-123");
        assertThat(envelope.tenantId()).isEqualTo("acme");
    }

    @Test
    void shouldFailForMalformedJson() {
        assertThatThrownBy(() -> parser.parseAndValidate("{not-json"))
            .isInstanceOf(NonRetryableProcessingException.class)
            .hasMessageContaining("Malformed JSON payload");
    }

    @Test
    void shouldFailForInvalidContract() {
        String invalidPayload = """
            {
              "type":"",
              "subject":"order-123",
              "occurredAt":"2026-02-22T00:00:00Z",
              "tenantId":"",
              "payload":{"amount":100}
            }
            """;

        assertThatThrownBy(() -> parser.parseAndValidate(invalidPayload))
            .isInstanceOf(NonRetryableProcessingException.class)
            .hasMessageContaining("must not be blank");
    }
}
