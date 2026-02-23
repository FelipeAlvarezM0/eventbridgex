package com.felipealvarez.platform.eventbridgex.kafka.consumer;

import com.felipealvarez.platform.eventbridgex.processing.ProcessingContext;
import org.springframework.stereotype.Component;

@Component
public class RetryPublishHook {

    public void afterPublishRetry(ProcessingContext context) {
        // Hook used by integration tests to simulate crash after retry publish and before ACK.
    }
}
