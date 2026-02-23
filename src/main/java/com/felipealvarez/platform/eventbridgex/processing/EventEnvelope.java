package com.felipealvarez.platform.eventbridgex.processing;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public record EventEnvelope(
    String eventId,
    @NotBlank String type,
    @NotBlank String subject,
    @NotNull Instant occurredAt,
    @NotBlank String tenantId,
    @NotNull JsonNode payload
) {
}
