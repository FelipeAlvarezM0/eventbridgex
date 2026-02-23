package com.felipealvarez.platform.eventbridgex.processing.classifier;

public class RetryableProcessingException extends ProcessingException {

    public RetryableProcessingException(String message, String reasonCode) {
        super(message, reasonCode);
    }

    public RetryableProcessingException(String message, String reasonCode, Throwable cause) {
        super(message, reasonCode, cause);
    }
}
