package com.felipealvarez.platform.eventbridgex.processing;

public enum AttemptStatus {
    SUCCEEDED,
    RETRIED,
    DLQ,
    DUPLICATE
}
