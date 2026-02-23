package com.felipealvarez.platform.eventbridgex.api;

import java.time.Instant;
import java.util.UUID;

public record DlqEventResponse(
    UUID id,
    String tenantId,
    String eventKey,
    String type,
    String subject,
    String sourceTopic,
    int attemptNo,
    String reasonCode,
    String errorMessage,
    Instant createdAt
) {
}
