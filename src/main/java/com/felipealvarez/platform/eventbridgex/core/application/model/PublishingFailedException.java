package com.felipealvarez.platform.eventbridgex.core.application.model;

public class PublishingFailedException extends RuntimeException {

    public PublishingFailedException(String message, Throwable cause) {
        super(message, cause);
    }
}
