package com.felipealvarez.platform.eventbridgex.idempotency;

public enum IdempotencyAcquisition {
    ACQUIRED,
    DUPLICATE_SUCCEEDED,
    ALREADY_IN_PROGRESS
}
