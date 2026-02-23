package com.felipealvarez.platform.eventbridgex.processing;

import com.felipealvarez.platform.eventbridgex.config.EventBridgeProperties;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.RetryDelayPort;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.stereotype.Component;

@Component
public class BackoffCalculator implements RetryDelayPort {

    private final EventBridgeProperties properties;

    public BackoffCalculator(EventBridgeProperties properties) {
        this.properties = properties;
    }

    @Override
    public long computeDelayMs(int nextAttempt) {
        int exponent = Math.max(0, nextAttempt - 2);
        double base = properties.getRetry().getBaseDelayMs() * Math.pow(2, exponent);
        long capped = (long) Math.min(base, properties.getRetry().getMaxDelayMs());
        double jitterPercent = properties.getRetry().getJitter();
        double jitterMultiplier = 1 + (ThreadLocalRandom.current().nextDouble(-jitterPercent, jitterPercent));
        long jittered = Math.max(1L, Math.round(capped * jitterMultiplier));
        return Math.min(jittered, properties.getRetry().getMaxDelayMs());
    }
}
