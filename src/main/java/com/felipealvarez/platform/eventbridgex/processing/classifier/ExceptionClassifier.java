package com.felipealvarez.platform.eventbridgex.processing.classifier;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.felipealvarez.platform.eventbridgex.config.EventBridgeProperties;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.ErrorClassifierPort;
import jakarta.validation.ValidationException;
import java.net.SocketTimeoutException;
import java.sql.SQLTransientException;
import java.util.concurrent.TimeoutException;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClientException;

@Component
public class ExceptionClassifier implements ErrorClassifierPort {

    private final EventBridgeProperties properties;

    public ExceptionClassifier(EventBridgeProperties properties) {
        this.properties = properties;
    }

    @Override
    public ErrorCategory classify(Throwable throwable, int attemptNo) {
        Throwable root = rootCause(throwable);

        if (root instanceof NonRetryableProcessingException
            || root instanceof JsonProcessingException
            || root instanceof ValidationException
            || root instanceof IllegalArgumentException) {
            return ErrorCategory.NON_RETRYABLE;
        }

        if (root instanceof RetryableProcessingException
            || root instanceof SQLTransientException
            || root instanceof TimeoutException
            || root instanceof SocketTimeoutException
            || root instanceof ResourceAccessException
            || root instanceof RestClientException) {
            return attemptNo >= properties.getRetry().getMaxAttempts()
                ? ErrorCategory.RETRY_EXHAUSTED
                : ErrorCategory.RETRYABLE;
        }

        return attemptNo >= properties.getRetry().getMaxAttempts()
            ? ErrorCategory.RETRY_EXHAUSTED
            : ErrorCategory.RETRYABLE;
    }

    @Override
    public String reasonCode(Throwable throwable, ErrorCategory category) {
        Throwable root = rootCause(throwable);
        if (root instanceof ProcessingException processingException) {
            return processingException.getReasonCode();
        }
        return switch (category) {
            case NON_RETRYABLE -> "NON_RETRYABLE_ERROR";
            case RETRYABLE -> "RETRYABLE_ERROR";
            case RETRY_EXHAUSTED -> "RETRY_EXHAUSTED";
        };
    }

    private Throwable rootCause(Throwable throwable) {
        Throwable current = throwable;
        while (current.getCause() != null && current.getCause() != current) {
            current = current.getCause();
        }
        return current;
    }
}
