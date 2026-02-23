package com.felipealvarez.platform.eventbridgex.processing;

import com.felipealvarez.platform.eventbridgex.core.application.port.out.DlqStorePort;
import com.felipealvarez.platform.eventbridgex.persistence.DlqEvent;
import com.felipealvarez.platform.eventbridgex.persistence.DlqEventRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class DlqEventStoreService implements DlqStorePort {

    private final DlqEventRepository repository;

    public DlqEventStoreService(DlqEventRepository repository) {
        this.repository = repository;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    @Override
    public void save(ProcessingContext context, String reasonCode, String errorMessage, String stackTrace) {
        DlqEvent event = new DlqEvent(
            context.tenantId(),
            context.eventKey(),
            context.type(),
            context.subject(),
            context.rawPayload(),
            context.headersJson(),
            context.sourceTopic(),
            context.attemptNo(),
            reasonCode,
            truncateError(errorMessage),
            truncateStackTrace(stackTrace)
        );
        repository.save(event);
    }

    private String truncateError(String value) {
        if (value == null || value.length() <= 1900) {
            return value;
        }
        return value.substring(0, 1900);
    }

    private String truncateStackTrace(String value) {
        if (value == null || value.length() <= 4_900) {
            return value;
        }
        return value.substring(0, 4_900);
    }
}
