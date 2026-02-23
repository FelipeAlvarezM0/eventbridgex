package com.felipealvarez.platform.eventbridgex.integration;

import static org.assertj.core.api.Assertions.assertThat;

import com.felipealvarez.platform.eventbridgex.EventBridgeXApplication;
import com.felipealvarez.platform.eventbridgex.kafka.consumer.RetryPublishHook;
import com.felipealvarez.platform.eventbridgex.persistence.DlqEventRepository;
import com.felipealvarez.platform.eventbridgex.persistence.ProcessedEventId;
import com.felipealvarez.platform.eventbridgex.persistence.ProcessedEventRepository;
import com.felipealvarez.platform.eventbridgex.persistence.ProcessedEventStatus;
import com.felipealvarez.platform.eventbridgex.persistence.ProcessingAttempt;
import com.felipealvarez.platform.eventbridgex.persistence.ProcessingAttemptRepository;
import com.felipealvarez.platform.eventbridgex.processing.AttemptStatus;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

@SpringBootTest(classes = EventBridgeXApplication.class)
@Testcontainers
@Tag("integration")
class EventBridgeXIntegrationTest {

    private static final String TOPIC_MAIN = "eventbridgex.main";
    private static final String TENANT = "acme";

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.6.1")
    );

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
        .withDatabaseName("eventbridgex")
        .withUsername("eventbridgex")
        .withPassword("eventbridgex");

    @DynamicPropertySource
    static void registerDynamicProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("eventbridgex.kafka.concurrency", () -> "4");
        registry.add("eventbridgex.retry.base-delay-ms", () -> "50");
        registry.add("eventbridgex.retry.max-delay-ms", () -> "500");
        registry.add("eventbridgex.retry.max-attempts", () -> "3");
        registry.add("eventbridgex.retry.jitter", () -> "0");
    }

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private ProcessingAttemptRepository processingAttemptRepository;

    @Autowired
    private DlqEventRepository dlqEventRepository;

    @Test
    void shouldProcessSuccess() {
        String eventKey = "evt-success-" + UUID.randomUUID();
        sendMainEvent(eventKey, eventKey, envelope(eventKey, null), 1);

        await(() -> processedEventRepository.findById(new ProcessedEventId(TENANT, eventKey))
            .map(event -> event.getStatus() == ProcessedEventStatus.SUCCEEDED)
            .orElse(false));
        await(() -> statusesFor(eventKey).contains(AttemptStatus.SUCCEEDED));
    }

    @Test
    void shouldDetectDuplicateAndAck() {
        String eventKey = "evt-dup-" + UUID.randomUUID();

        sendMainEvent(eventKey, eventKey, envelope(eventKey, null), 1);
        await(() -> statusesFor(eventKey).contains(AttemptStatus.SUCCEEDED));

        sendMainEvent(eventKey, eventKey, envelope(eventKey, null), 1);
        await(() -> statusesFor(eventKey).contains(AttemptStatus.DUPLICATE));

        List<ProcessingAttempt> attempts = processingAttemptRepository.findByEventKeyOrderByCreatedAtAsc(eventKey);
        assertThat(attempts).hasSize(2);
        assertThat(statusesFor(eventKey)).containsExactlyInAnyOrder(AttemptStatus.SUCCEEDED, AttemptStatus.DUPLICATE);
    }

    @Test
    void shouldRouteRetryableToRetryTopicThenSucceed() {
        String eventKey = "evt-retry-" + UUID.randomUUID();
        sendMainEvent(eventKey, eventKey, envelope(eventKey, "RETRYABLE_ONCE"), 1);

        await(() -> statusesFor(eventKey).contains(AttemptStatus.RETRIED));
        await(() -> statusesFor(eventKey).contains(AttemptStatus.SUCCEEDED));
        assertThat(dlqEventRepository.countByEventKey(eventKey)).isZero();
    }

    @Test
    void shouldRouteNonRetryableToDlq() {
        String eventKey = "evt-dlq-" + UUID.randomUUID();
        sendMainEvent(eventKey, eventKey, envelope(eventKey, "NON_RETRYABLE"), 1);

        await(() -> statusesFor(eventKey).contains(AttemptStatus.DLQ));
        await(() -> dlqEventRepository.countByEventKey(eventKey) == 1);
    }

    @Test
    void shouldBeCrashSafeWhenFailureOccursAfterRetryPublishBeforeAck() {
        String eventKey = "evt-crash-" + UUID.randomUUID();
        CrashOnceRetryPublishHook.enableCrashOnce();

        sendMainEvent(eventKey, eventKey, envelope(eventKey, "RETRYABLE_ONCE"), 1);

        await(() -> statusesFor(eventKey).contains(AttemptStatus.SUCCEEDED));
        await(() -> attemptCount(eventKey, AttemptStatus.DUPLICATE) >= 1);
        await(() -> processedEventRepository.findById(new ProcessedEventId(TENANT, eventKey))
            .map(event -> event.getStatus() == ProcessedEventStatus.SUCCEEDED)
            .orElse(false));
        assertThat(attemptCount(eventKey, AttemptStatus.SUCCEEDED)).isEqualTo(1);
    }

    @Test
    void shouldKeepIdempotencyWithTenParallelDuplicates() {
        String eventKey = "evt-parallel-" + UUID.randomUUID();
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            futures.add(CompletableFuture.runAsync(() ->
                sendMainEvent(eventKey, eventKey, envelope(eventKey, null), 1)
            ));
        }
        futures.forEach(CompletableFuture::join);

        await(() -> attemptCount(eventKey, AttemptStatus.SUCCEEDED) == 1);
        await(() -> attemptCount(eventKey, AttemptStatus.DUPLICATE) >= 9);
    }

    private Set<AttemptStatus> statusesFor(String eventKey) {
        return processingAttemptRepository.findByEventKeyOrderByCreatedAtAsc(eventKey)
            .stream()
            .map(ProcessingAttempt::getStatus)
            .collect(java.util.stream.Collectors.toSet());
    }

    private long attemptCount(String eventKey, AttemptStatus status) {
        return processingAttemptRepository.findByEventKeyOrderByCreatedAtAsc(eventKey)
            .stream()
            .filter(attempt -> attempt.getStatus() == status)
            .count();
    }

    private void sendMainEvent(String kafkaKey, String eventIdHeader, String payload, int attemptNo) {
        ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC_MAIN, kafkaKey, payload);
        record.headers().add("x-event-id", eventIdHeader.getBytes(StandardCharsets.UTF_8));
        record.headers().add("x-correlation-id", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
        record.headers().add("x-attempt", String.valueOf(attemptNo).getBytes(StandardCharsets.UTF_8));
        try {
            kafkaTemplate.send(record).get(10, TimeUnit.SECONDS);
        } catch (Exception exception) {
            throw new IllegalStateException("Failed to produce event for integration test", exception);
        }
    }

    private String envelope(String eventKey, String simulate) {
        String simulatePart = simulate == null ? "" : ",\"simulate\":\"" + simulate + "\"";
        return """
            {
              "eventId":"%s",
              "type":"ORDER_CREATED",
              "subject":"order-123",
              "occurredAt":"2026-02-22T00:00:00Z",
              "tenantId":"acme",
              "payload":{"orderId":"order-123"%s}
            }
            """.formatted(eventKey, simulatePart);
    }

    private void await(Check check) {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        AssertionError lastError = null;
        while (System.nanoTime() < deadline) {
            try {
                if (check.ok()) {
                    return;
                }
            } catch (AssertionError error) {
                lastError = error;
            } catch (RuntimeException ignored) {
                // Retry until timeout.
            }

            try {
                Thread.sleep(150);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting test condition", exception);
            }
        }
        if (lastError != null) {
            throw lastError;
        }
        throw new AssertionError("Timed out waiting for condition");
    }

    @FunctionalInterface
    private interface Check {
        boolean ok();
    }

    @TestConfiguration
    static class IntegrationHooksConfig {
        @Bean
        @Primary
        RetryPublishHook crashOnceRetryPublishHook() {
            return new CrashOnceRetryPublishHook();
        }
    }

    static class CrashOnceRetryPublishHook extends RetryPublishHook {
        private static final AtomicBoolean SHOULD_CRASH_ONCE = new AtomicBoolean(false);

        static void enableCrashOnce() {
            SHOULD_CRASH_ONCE.set(true);
        }

        @Override
        public void afterPublishRetry(com.felipealvarez.platform.eventbridgex.processing.ProcessingContext context) {
            if (SHOULD_CRASH_ONCE.compareAndSet(true, false)) {
                throw new IllegalStateException("Simulated crash after retry publish and before ack");
            }
        }
    }
}
