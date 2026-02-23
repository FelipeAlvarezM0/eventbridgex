package com.felipealvarez.platform.eventbridgex.processing;

public record ProcessingContext(
    String correlationId,
    String tenantId,
    String eventKey,
    String kafkaKey,
    String type,
    String subject,
    int attemptNo,
    String sourceTopic,
    int partition,
    long offset,
    String headersJson,
    String rawPayload
) {
}
