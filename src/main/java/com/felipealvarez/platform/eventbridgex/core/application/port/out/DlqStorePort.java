package com.felipealvarez.platform.eventbridgex.core.application.port.out;

import com.felipealvarez.platform.eventbridgex.processing.ProcessingContext;

public interface DlqStorePort {

    void save(ProcessingContext context, String reasonCode, String errorMessage, String stackTrace);
}
