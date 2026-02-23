package com.felipealvarez.platform.eventbridgex.processing.classifier;

public class NonRetryableProcessingException extends ProcessingException {

    public NonRetryableProcessingException(String message, String reasonCode) {
        super(message, reasonCode);
    }

    public NonRetryableProcessingException(String message, String reasonCode, Throwable cause) {
        super(message, reasonCode, cause);
    }
}
