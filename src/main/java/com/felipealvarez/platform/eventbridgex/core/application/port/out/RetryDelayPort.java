package com.felipealvarez.platform.eventbridgex.core.application.port.out;

public interface RetryDelayPort {

    long computeDelayMs(int nextAttempt);
}
