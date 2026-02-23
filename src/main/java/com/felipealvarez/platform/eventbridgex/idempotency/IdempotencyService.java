package com.felipealvarez.platform.eventbridgex.idempotency;

import com.felipealvarez.platform.eventbridgex.config.EventBridgeProperties;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.IdempotencyPort;
import com.felipealvarez.platform.eventbridgex.persistence.ProcessedEventId;
import com.felipealvarez.platform.eventbridgex.persistence.ProcessedEventRepository;
import com.felipealvarez.platform.eventbridgex.persistence.ProcessedEventStatus;
import java.time.Instant;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class IdempotencyService implements IdempotencyPort {

    private final ProcessedEventRepository repository;
    private final EventBridgeProperties properties;

    public IdempotencyService(ProcessedEventRepository repository, EventBridgeProperties properties) {
        this.repository = repository;
        this.properties = properties;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    @Override
    public IdempotencyAcquisition acquireForProcessing(String tenantId, String eventKey) {
        int inserted = repository.insertInProgress(tenantId, eventKey);
        if (inserted == 1) {
            return IdempotencyAcquisition.ACQUIRED;
        }

        ProcessedEventStatus status = repository.findById(new ProcessedEventId(tenantId, eventKey))
            .map(processedEvent -> processedEvent.getStatus())
            .orElse(ProcessedEventStatus.FAILED);

        if (status == ProcessedEventStatus.SUCCEEDED) {
            return IdempotencyAcquisition.DUPLICATE_SUCCEEDED;
        }

        if (status == ProcessedEventStatus.FAILED) {
            int recovered = repository.recoverFailedToInProgress(tenantId, eventKey);
            return recovered == 1 ? IdempotencyAcquisition.ACQUIRED : IdempotencyAcquisition.ALREADY_IN_PROGRESS;
        }

        Instant staleBefore = Instant.now().minusMillis(properties.getIdempotency().getInProgressTimeoutMs());
        int stolen = repository.stealStaleInProgress(tenantId, eventKey, staleBefore);
        if (stolen == 1) {
            return IdempotencyAcquisition.ACQUIRED;
        }

        return IdempotencyAcquisition.ALREADY_IN_PROGRESS;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    @Override
    public void markSucceeded(String tenantId, String eventKey) {
        repository.markSucceeded(tenantId, eventKey);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    @Override
    public void markFailed(String tenantId, String eventKey, String errorMessage) {
        repository.markFailed(tenantId, eventKey, truncate(errorMessage));
    }

    private String truncate(String errorMessage) {
        if (errorMessage == null || errorMessage.length() <= 1900) {
            return errorMessage;
        }
        return errorMessage.substring(0, 1900);
    }
}
