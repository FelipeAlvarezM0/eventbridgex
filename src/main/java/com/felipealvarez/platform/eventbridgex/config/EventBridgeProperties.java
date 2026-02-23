package com.felipealvarez.platform.eventbridgex.config;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.DecimalMax;
import jakarta.validation.constraints.DecimalMin;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties(prefix = "eventbridgex")
public class EventBridgeProperties {

    private final Kafka kafka = new Kafka();
    private final Retry retry = new Retry();
    private final Admin admin = new Admin();
    private final Observability observability = new Observability();
    private final Idempotency idempotency = new Idempotency();

    @NotBlank
    private String adminToken = "change-me";

    public Kafka getKafka() {
        return kafka;
    }

    public Retry getRetry() {
        return retry;
    }

    public Admin getAdmin() {
        return admin;
    }

    public Observability getObservability() {
        return observability;
    }

    public Idempotency getIdempotency() {
        return idempotency;
    }

    public String getAdminToken() {
        return adminToken;
    }

    public void setAdminToken(String adminToken) {
        this.adminToken = adminToken;
    }

    public static class Kafka {
        @NotBlank
        private String mainTopic = "eventbridgex.main";

        @NotBlank
        private String retryTopic = "eventbridgex.retry";

        @NotBlank
        private String dlqTopic = "eventbridgex.dlq";

        @NotBlank
        private String consumerGroup = "eventbridgex-consumer";

        @Min(1)
        @Max(64)
        private int concurrency = 3;

        public String getMainTopic() {
            return mainTopic;
        }

        public void setMainTopic(String mainTopic) {
            this.mainTopic = mainTopic;
        }

        public String getRetryTopic() {
            return retryTopic;
        }

        public void setRetryTopic(String retryTopic) {
            this.retryTopic = retryTopic;
        }

        public String getDlqTopic() {
            return dlqTopic;
        }

        public void setDlqTopic(String dlqTopic) {
            this.dlqTopic = dlqTopic;
        }

        public String getConsumerGroup() {
            return consumerGroup;
        }

        public void setConsumerGroup(String consumerGroup) {
            this.consumerGroup = consumerGroup;
        }

        public int getConcurrency() {
            return concurrency;
        }

        public void setConcurrency(int concurrency) {
            this.concurrency = concurrency;
        }
    }

    public static class Retry {
        @Min(1)
        private int maxAttempts = 8;

        @Min(1)
        private long baseDelayMs = 500;

        @Min(1)
        private long maxDelayMs = 60_000;

        @DecimalMin("0.0")
        @DecimalMax("1.0")
        private double jitter = 0.2;

        public int getMaxAttempts() {
            return maxAttempts;
        }

        public void setMaxAttempts(int maxAttempts) {
            this.maxAttempts = maxAttempts;
        }

        public long getBaseDelayMs() {
            return baseDelayMs;
        }

        public void setBaseDelayMs(long baseDelayMs) {
            this.baseDelayMs = baseDelayMs;
        }

        public long getMaxDelayMs() {
            return maxDelayMs;
        }

        public void setMaxDelayMs(long maxDelayMs) {
            this.maxDelayMs = maxDelayMs;
        }

        public double getJitter() {
            return jitter;
        }

        public void setJitter(double jitter) {
            this.jitter = jitter;
        }
    }

    public static class Admin {
        @Min(1)
        @Max(1000)
        private int rateLimitPerMinute = 60;

        public int getRateLimitPerMinute() {
            return rateLimitPerMinute;
        }

        public void setRateLimitPerMinute(int rateLimitPerMinute) {
            this.rateLimitPerMinute = rateLimitPerMinute;
        }
    }

    public static class Observability {
        @Min(1000)
        private long lagRefreshMs = 15000;

        public long getLagRefreshMs() {
            return lagRefreshMs;
        }

        public void setLagRefreshMs(long lagRefreshMs) {
            this.lagRefreshMs = lagRefreshMs;
        }
    }

    public static class Idempotency {
        @Min(1000)
        private long inProgressTimeoutMs = 300000;

        public long getInProgressTimeoutMs() {
            return inProgressTimeoutMs;
        }

        public void setInProgressTimeoutMs(long inProgressTimeoutMs) {
            this.inProgressTimeoutMs = inProgressTimeoutMs;
        }
    }
}
