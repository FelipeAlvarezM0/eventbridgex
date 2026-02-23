package com.felipealvarez.platform.eventbridgex.processing.classifier;

import static org.assertj.core.api.Assertions.assertThat;

import com.felipealvarez.platform.eventbridgex.config.EventBridgeProperties;
import org.junit.jupiter.api.Test;

class ExceptionClassifierTest {

    private final EventBridgeProperties properties = new EventBridgeProperties();
    private final ExceptionClassifier classifier = new ExceptionClassifier(properties);

    @Test
    void shouldClassifyNonRetryableErrors() {
        ErrorCategory category = classifier.classify(
            new NonRetryableProcessingException("bad payload", "INVALID_EVENT"),
            1
        );

        assertThat(category).isEqualTo(ErrorCategory.NON_RETRYABLE);
        assertThat(classifier.reasonCode(new NonRetryableProcessingException("bad payload", "INVALID_EVENT"), category))
            .isEqualTo("INVALID_EVENT");
    }

    @Test
    void shouldClassifyRetryableErrorsWithinLimit() {
        properties.getRetry().setMaxAttempts(3);

        ErrorCategory category = classifier.classify(
            new RetryableProcessingException("downstream timeout", "DOWNSTREAM_TIMEOUT"),
            1
        );

        assertThat(category).isEqualTo(ErrorCategory.RETRYABLE);
    }

    @Test
    void shouldClassifyRetryExhaustedAfterMaxAttempts() {
        properties.getRetry().setMaxAttempts(3);

        ErrorCategory category = classifier.classify(
            new RetryableProcessingException("downstream timeout", "DOWNSTREAM_TIMEOUT"),
            3
        );

        assertThat(category).isEqualTo(ErrorCategory.RETRY_EXHAUSTED);
    }
}
