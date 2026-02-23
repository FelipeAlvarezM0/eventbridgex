package com.felipealvarez.platform.eventbridgex.core.application.service;

import com.felipealvarez.platform.eventbridgex.core.application.model.ProcessingDecision;
import com.felipealvarez.platform.eventbridgex.core.application.model.PublishingFailedException;
import com.felipealvarez.platform.eventbridgex.core.application.port.in.ProcessEventUseCase;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.AuditPort;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.BusinessHandlerPort;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.DlqStorePort;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.ErrorClassifierPort;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.EventRoutingPort;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.IdempotencyPort;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.MetricsPort;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.RetryDelayPort;
import com.felipealvarez.platform.eventbridgex.idempotency.IdempotencyAcquisition;
import com.felipealvarez.platform.eventbridgex.processing.AttemptStatus;
import com.felipealvarez.platform.eventbridgex.processing.EventEnvelope;
import com.felipealvarez.platform.eventbridgex.processing.ProcessingContext;
import com.felipealvarez.platform.eventbridgex.processing.classifier.ErrorCategory;
import com.felipealvarez.platform.eventbridgex.processing.classifier.RetryableProcessingException;
public class ProcessEventService implements ProcessEventUseCase {

    private final IdempotencyPort idempotencyPort;
    private final BusinessHandlerPort businessHandlerPort;
    private final ErrorClassifierPort errorClassifierPort;
    private final RetryDelayPort retryDelayPort;
    private final EventRoutingPort eventRoutingPort;
    private final AuditPort auditPort;
    private final DlqStorePort dlqStorePort;
    private final MetricsPort metricsPort;

    public ProcessEventService(
        IdempotencyPort idempotencyPort,
        BusinessHandlerPort businessHandlerPort,
        ErrorClassifierPort errorClassifierPort,
        RetryDelayPort retryDelayPort,
        EventRoutingPort eventRoutingPort,
        AuditPort auditPort,
        DlqStorePort dlqStorePort,
        MetricsPort metricsPort
    ) {
        this.idempotencyPort = idempotencyPort;
        this.businessHandlerPort = businessHandlerPort;
        this.errorClassifierPort = errorClassifierPort;
        this.retryDelayPort = retryDelayPort;
        this.eventRoutingPort = eventRoutingPort;
        this.auditPort = auditPort;
        this.dlqStorePort = dlqStorePort;
        this.metricsPort = metricsPort;
    }

    @Override
    public ProcessingDecision process(EventEnvelope envelope, ProcessingContext context, long startedAtNanos) {
        IdempotencyAcquisition acquisition = idempotencyPort.acquireForProcessing(context.tenantId(), context.eventKey());

        if (acquisition == IdempotencyAcquisition.DUPLICATE_SUCCEEDED) {
            int durationMs = elapsedMs(startedAtNanos);
            auditPort.record(context, AttemptStatus.DUPLICATE, "DUPLICATE_EVENT", null, durationMs);
            metricsPort.recordDuplicate(durationMs);
            return ProcessingDecision.duplicate(durationMs);
        }

        if (acquisition == IdempotencyAcquisition.ALREADY_IN_PROGRESS) {
            return handleFailure(
                context,
                new RetryableProcessingException("Event is currently in progress by another consumer", "EVENT_IN_PROGRESS"),
                startedAtNanos
            );
        }

        try {
            businessHandlerPort.handle(envelope, context);
            idempotencyPort.markSucceeded(context.tenantId(), context.eventKey());
            int durationMs = elapsedMs(startedAtNanos);
            auditPort.record(context, AttemptStatus.SUCCEEDED, "SUCCESS", null, durationMs);
            metricsPort.recordProcessed(durationMs);
            return ProcessingDecision.success(durationMs);
        } catch (Exception exception) {
            idempotencyPort.markFailed(
                context.tenantId(),
                context.eventKey(),
                exception.getClass().getSimpleName() + ": " + exception.getMessage()
            );
            return handleFailure(context, exception, startedAtNanos);
        }
    }

    @Override
    public ProcessingDecision handleFailure(ProcessingContext context, Throwable throwable, long startedAtNanos) {
        ErrorCategory category = errorClassifierPort.classify(throwable, context.attemptNo());
        String reasonCode = category == ErrorCategory.RETRY_EXHAUSTED
            ? "RETRY_EXHAUSTED"
            : errorClassifierPort.reasonCode(throwable, category);
        String errorMessage = messageForAudit(throwable);
        int durationMs = elapsedMs(startedAtNanos);

        if (category == ErrorCategory.RETRYABLE) {
            int nextAttempt = context.attemptNo() + 1;
            long delayMs = retryDelayPort.computeDelayMs(nextAttempt);
            long notBeforeEpochMs = System.currentTimeMillis() + delayMs;
            try {
                eventRoutingPort.publishRetry(context, reasonCode, nextAttempt, notBeforeEpochMs);
            } catch (Exception exception) {
                throw new PublishingFailedException("Failed to publish retry event", exception);
            }
            auditPort.record(context, AttemptStatus.RETRIED, reasonCode, errorMessage, durationMs);
            metricsPort.recordRetried(durationMs, reasonCode, nextAttempt);
            return ProcessingDecision.retry(reasonCode, durationMs);
        }

        try {
            eventRoutingPort.publishDlq(context, reasonCode);
        } catch (Exception exception) {
            throw new PublishingFailedException("Failed to publish DLQ event", exception);
        }
        dlqStorePort.save(context, reasonCode, errorMessage, stackTraceForAudit(throwable));
        auditPort.record(context, AttemptStatus.DLQ, reasonCode, errorMessage, durationMs);
        metricsPort.recordDlq(durationMs, reasonCode);
        return ProcessingDecision.dlq(reasonCode, durationMs);
    }

    private int elapsedMs(long startedAtNanos) {
        return (int) ((System.nanoTime() - startedAtNanos) / 1_000_000L);
    }

    private String messageForAudit(Throwable throwable) {
        Throwable root = rootCause(throwable);
        return root.getClass().getSimpleName() + ": " + root.getMessage();
    }

    private String stackTraceForAudit(Throwable throwable) {
        Throwable root = rootCause(throwable);
        StringBuilder builder = new StringBuilder();
        builder.append(root.getClass().getName()).append(": ").append(root.getMessage()).append('\n');
        StackTraceElement[] elements = root.getStackTrace();
        int max = Math.min(elements.length, 40);
        for (int i = 0; i < max; i++) {
            builder.append("  at ").append(elements[i]).append('\n');
        }
        return builder.toString();
    }

    private Throwable rootCause(Throwable throwable) {
        Throwable current = throwable;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return current;
    }
}
