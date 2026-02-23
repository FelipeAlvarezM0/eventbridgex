package com.felipealvarez.platform.eventbridgex.core.application.port.out;

import com.felipealvarez.platform.eventbridgex.idempotency.IdempotencyAcquisition;

public interface IdempotencyPort {

    IdempotencyAcquisition acquireForProcessing(String tenantId, String eventKey);

    void markSucceeded(String tenantId, String eventKey);

    void markFailed(String tenantId, String eventKey, String errorMessage);
}
