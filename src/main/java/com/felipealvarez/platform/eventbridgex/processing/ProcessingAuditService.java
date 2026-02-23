package com.felipealvarez.platform.eventbridgex.processing;

import com.felipealvarez.platform.eventbridgex.core.application.port.out.AuditPort;
import com.felipealvarez.platform.eventbridgex.persistence.ProcessingAttempt;
import com.felipealvarez.platform.eventbridgex.persistence.ProcessingAttemptRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ProcessingAuditService implements AuditPort {

    private static final int ERROR_MAX_LENGTH = 1_900;

    private final ProcessingAttemptRepository repository;

    public ProcessingAuditService(ProcessingAttemptRepository repository) {
        this.repository = repository;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    @Override
    public void record(
        ProcessingContext context,
        AttemptStatus status,
        String reasonCode,
        String errorMessage,
        int durationMs
    ) {
        ProcessingAttempt attempt = new ProcessingAttempt(
            context.tenantId(),
            context.eventKey(),
            context.type(),
            context.subject(),
            context.attemptNo(),
            status,
            reasonCode,
            truncate(errorMessage),
            durationMs
        );
        repository.save(attempt);
    }

    private String truncate(String value) {
        if (value == null || value.length() <= ERROR_MAX_LENGTH) {
            return value;
        }
        return value.substring(0, ERROR_MAX_LENGTH);
    }
}
