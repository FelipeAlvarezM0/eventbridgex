package com.felipealvarez.platform.eventbridgex.processing;

import static org.assertj.core.api.Assertions.assertThat;

import com.felipealvarez.platform.eventbridgex.config.EventBridgeProperties;
import org.junit.jupiter.api.Test;

class BackoffCalculatorTest {

    @Test
    void shouldCalculateExponentialBackoffWithoutJitter() {
        EventBridgeProperties properties = new EventBridgeProperties();
        properties.getRetry().setBaseDelayMs(500);
        properties.getRetry().setMaxDelayMs(60_000);
        properties.getRetry().setJitter(0);
        BackoffCalculator calculator = new BackoffCalculator(properties);

        assertThat(calculator.computeDelayMs(2)).isEqualTo(500);
        assertThat(calculator.computeDelayMs(3)).isEqualTo(1_000);
        assertThat(calculator.computeDelayMs(4)).isEqualTo(2_000);
    }

    @Test
    void shouldCapBackoffToMaxDelay() {
        EventBridgeProperties properties = new EventBridgeProperties();
        properties.getRetry().setBaseDelayMs(500);
        properties.getRetry().setMaxDelayMs(2_000);
        properties.getRetry().setJitter(0);
        BackoffCalculator calculator = new BackoffCalculator(properties);

        assertThat(calculator.computeDelayMs(8)).isEqualTo(2_000);
    }
}
