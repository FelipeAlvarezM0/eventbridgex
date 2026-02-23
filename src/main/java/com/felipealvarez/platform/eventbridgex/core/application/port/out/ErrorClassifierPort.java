package com.felipealvarez.platform.eventbridgex.core.application.port.out;

import com.felipealvarez.platform.eventbridgex.processing.classifier.ErrorCategory;

public interface ErrorClassifierPort {

    ErrorCategory classify(Throwable throwable, int attemptNo);

    String reasonCode(Throwable throwable, ErrorCategory category);
}
