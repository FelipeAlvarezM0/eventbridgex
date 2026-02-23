package com.felipealvarez.platform.eventbridgex.idempotency;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.felipealvarez.platform.eventbridgex.processing.EventEnvelope;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class IdempotencyKeyResolverTest {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final IdempotencyKeyResolver resolver = new IdempotencyKeyResolver();

    @Test
    void shouldUseHeaderEventIdFirst() {
        EventEnvelope envelope = envelopeWithEventId("event-from-payload");

        String key = resolver.resolve("event-from-header", envelope, "{\"a\":1}");

        assertThat(key).isEqualTo("event-from-header");
    }

    @Test
    void shouldUsePayloadEventIdWhenHeaderMissing() {
        EventEnvelope envelope = envelopeWithEventId("event-from-payload");

        String key = resolver.resolve(null, envelope, "{\"a\":1}");

        assertThat(key).isEqualTo("event-from-payload");
    }

    @Test
    void shouldGenerateHashWhenEventIdMissing() {
        EventEnvelope envelope = new EventEnvelope(
            null,
            "ORDER_CREATED",
            "order-123",
            Instant.parse("2026-02-22T00:00:00Z"),
            "acme",
            objectMapper.createObjectNode().put("amount", 100)
        );

        String key = resolver.resolve(null, envelope, "{\"amount\":100}");

        assertThat(key).hasSize(64);
        assertThat(key).isEqualTo(resolver.resolve(null, envelope, "{\"amount\":100}"));
    }

    private EventEnvelope envelopeWithEventId(String eventId) {
        return new EventEnvelope(
            eventId,
            "ORDER_CREATED",
            "order-123",
            Instant.parse("2026-02-22T00:00:00Z"),
            "acme",
            objectMapper.createObjectNode().put("amount", 100)
        );
    }
}
