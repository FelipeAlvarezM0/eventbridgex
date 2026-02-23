package com.felipealvarez.platform.eventbridgex.processing.classifier;

public abstract class ProcessingException extends RuntimeException {

    private final String reasonCode;

    protected ProcessingException(String message, String reasonCode) {
        super(message);
        this.reasonCode = reasonCode;
    }

    protected ProcessingException(String message, String reasonCode, Throwable cause) {
        super(message, cause);
        this.reasonCode = reasonCode;
    }

    public String getReasonCode() {
        return reasonCode;
    }
}
