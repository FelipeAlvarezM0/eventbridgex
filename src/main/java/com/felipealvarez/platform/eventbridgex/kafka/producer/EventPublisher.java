package com.felipealvarez.platform.eventbridgex.kafka.producer;

import com.felipealvarez.platform.eventbridgex.config.EventBridgeProperties;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.EventRoutingPort;
import com.felipealvarez.platform.eventbridgex.kafka.EventHeaders;
import com.felipealvarez.platform.eventbridgex.processing.ProcessingContext;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class EventPublisher implements EventRoutingPort {

    private static final Duration SEND_TIMEOUT = Duration.ofSeconds(10);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final EventBridgeProperties properties;

    public EventPublisher(KafkaTemplate<String, String> kafkaTemplate, EventBridgeProperties properties) {
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
    }

    @Override
    public void publishRetry(ProcessingContext context, String reasonCode, int nextAttempt, long notBeforeEpochMs) {
        ProducerRecord<String, String> record = new ProducerRecord<>(
            properties.getKafka().getRetryTopic(),
            context.eventKey(),
            context.rawPayload()
        );
        addStandardHeaders(record, context.correlationId(), context.eventKey(), reasonCode, nextAttempt);
        record.headers().add("x-tenant-id", context.tenantId().getBytes(StandardCharsets.UTF_8));
        record.headers().add("x-source-topic", context.sourceTopic().getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.NOT_BEFORE_EPOCH_MS, String.valueOf(notBeforeEpochMs).getBytes(StandardCharsets.UTF_8));
        sendAndWait(record);
    }

    @Override
    public void publishDlq(ProcessingContext context, String reasonCode) {
        ProducerRecord<String, String> record = new ProducerRecord<>(
            properties.getKafka().getDlqTopic(),
            context.eventKey(),
            context.rawPayload()
        );
        addStandardHeaders(record, context.correlationId(), context.eventKey(), reasonCode, context.attemptNo());
        record.headers().add("x-tenant-id", context.tenantId().getBytes(StandardCharsets.UTF_8));
        record.headers().add("x-source-topic", context.sourceTopic().getBytes(StandardCharsets.UTF_8));
        sendAndWait(record);
    }

    public void publishMainFromDlq(String payload, String tenantId, String eventKey) {
        ProducerRecord<String, String> record = new ProducerRecord<>(
            properties.getKafka().getMainTopic(),
            eventKey,
            payload
        );
        String correlationId = UUID.randomUUID().toString();
        addStandardHeaders(record, correlationId, eventKey, "ADMIN_RETRY", 1);
        record.headers().add("x-tenant-id", tenantId.getBytes(StandardCharsets.UTF_8));
        sendAndWait(record);
    }

    private void addStandardHeaders(
        ProducerRecord<String, String> record,
        String correlationId,
        String eventId,
        String reasonCode,
        int attempt
    ) {
        record.headers().add(EventHeaders.CORRELATION_ID, correlationId.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.EVENT_ID, eventId.getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.ATTEMPT, String.valueOf(attempt).getBytes(StandardCharsets.UTF_8));
        record.headers().add(EventHeaders.REASON, reasonCode.getBytes(StandardCharsets.UTF_8));
    }

    private void sendAndWait(ProducerRecord<String, String> record) {
        try {
            kafkaTemplate.send(record).get(SEND_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception exception) {
            throw new IllegalStateException("Failed to publish message to Kafka", exception);
        }
    }
}
