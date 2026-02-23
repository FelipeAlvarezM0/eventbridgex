package com.felipealvarez.platform.eventbridgex.kafka.consumer;

import com.felipealvarez.platform.eventbridgex.core.application.model.DecisionType;
import com.felipealvarez.platform.eventbridgex.core.application.model.ProcessingDecision;
import com.felipealvarez.platform.eventbridgex.core.application.model.PublishingFailedException;
import com.felipealvarez.platform.eventbridgex.core.application.port.in.ProcessEventUseCase;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.MetricsPort;
import com.felipealvarez.platform.eventbridgex.idempotency.IdempotencyKeyResolver;
import com.felipealvarez.platform.eventbridgex.kafka.EventHeaders;
import com.felipealvarez.platform.eventbridgex.kafka.KafkaHeaderAccessor;
import com.felipealvarez.platform.eventbridgex.observability.ProcessingLogContext;
import com.felipealvarez.platform.eventbridgex.processing.EventEnvelope;
import com.felipealvarez.platform.eventbridgex.processing.EventEnvelopeParser;
import com.felipealvarez.platform.eventbridgex.processing.ProcessingContext;
import com.felipealvarez.platform.eventbridgex.processing.classifier.RetryableProcessingException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

@Component
public class EventConsumer {

    private static final Logger LOGGER = LoggerFactory.getLogger(EventConsumer.class);

    private final EventEnvelopeParser parser;
    private final IdempotencyKeyResolver idempotencyKeyResolver;
    private final KafkaHeaderAccessor headerAccessor;
    private final ProcessEventUseCase processEventUseCase;
    private final MetricsPort metricsPort;
    private final ObservationRegistry observationRegistry;
    private final ObjectMapper objectMapper;
    private final RetryPublishHook retryPublishHook;

    public EventConsumer(
        EventEnvelopeParser parser,
        IdempotencyKeyResolver idempotencyKeyResolver,
        KafkaHeaderAccessor headerAccessor,
        ProcessEventUseCase processEventUseCase,
        MetricsPort metricsPort,
        ObservationRegistry observationRegistry,
        ObjectMapper objectMapper,
        RetryPublishHook retryPublishHook
    ) {
        this.parser = parser;
        this.idempotencyKeyResolver = idempotencyKeyResolver;
        this.headerAccessor = headerAccessor;
        this.processEventUseCase = processEventUseCase;
        this.metricsPort = metricsPort;
        this.observationRegistry = observationRegistry;
        this.objectMapper = objectMapper;
        this.retryPublishHook = retryPublishHook;
    }

    @KafkaListener(
        topics = {"${eventbridgex.kafka.main-topic}", "${eventbridgex.kafka.retry-topic}"},
        groupId = "${eventbridgex.kafka.consumer-group}",
        containerFactory = "eventBridgeKafkaListenerContainerFactory"
    )
    public void consume(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        Observation.createNotStarted("event.consume", observationRegistry)
            .lowCardinalityKeyValue("topic", record.topic())
            .observe(() -> handleRecord(record, acknowledgment));
    }

    private void handleRecord(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        long startedAtNanos = System.nanoTime();
        metricsPort.incrementConsumed();

        EventEnvelope envelope = null;
        ProcessingContext context = null;

        try {
            String rawPayload = record.value();
            envelope = parser.parseAndValidate(rawPayload);
            String correlationId = readOrGenerateCorrelationId(record);
            int attemptNo = readAttempt(record);
            String headerEventId = headerAccessor.getString(record.headers(), EventHeaders.EVENT_ID);
            String eventKey = idempotencyKeyResolver.resolve(headerEventId, envelope, rawPayload);

            context = new ProcessingContext(
                correlationId,
                envelope.tenantId(),
                eventKey,
                record.key(),
                envelope.type(),
                envelope.subject(),
                attemptNo,
                record.topic(),
                record.partition(),
                record.offset(),
                headersToJson(record),
                rawPayload
            );

            delayIfNeeded(record);

            try (ProcessingLogContext ignored = ProcessingLogContext.open(context)) {
                ProcessingDecision decision = processEventUseCase.process(envelope, context, startedAtNanos);
                if (decision.type() == DecisionType.RETRY) {
                    retryPublishHook.afterPublishRetry(context);
                }
                logDecision(decision);
                acknowledgment.acknowledge();
            }
        } catch (PublishingFailedException exception) {
            LOGGER.error("Failed to route event to retry/DLQ; message will be reprocessed", exception);
            throw exception;
        } catch (Exception exception) {
            ProcessingContext fallbackContext = context == null ? fallbackContext(record) : context;
            try (ProcessingLogContext ignored = ProcessingLogContext.open(fallbackContext)) {
                ProcessingDecision decision = processEventUseCase.handleFailure(fallbackContext, exception, startedAtNanos);
                if (decision.type() == DecisionType.RETRY) {
                    retryPublishHook.afterPublishRetry(fallbackContext);
                }
                logDecision(decision);
                acknowledgment.acknowledge();
            } catch (PublishingFailedException publishException) {
                LOGGER.error("Failed to route event to retry/DLQ; message will be reprocessed", publishException);
                throw publishException;
            }
        }
    }

    private void delayIfNeeded(ConsumerRecord<String, String> record) {
        Long notBeforeEpochMs = headerAccessor.getLong(record.headers(), EventHeaders.NOT_BEFORE_EPOCH_MS);
        if (notBeforeEpochMs == null) {
            return;
        }
        long sleepMs = notBeforeEpochMs - System.currentTimeMillis();
        if (sleepMs <= 0) {
            return;
        }
        try {
            Thread.sleep(sleepMs);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new RetryableProcessingException("Retry delay interrupted", "RETRY_DELAY_INTERRUPTED", exception);
        }
    }

    private ProcessingContext fallbackContext(ConsumerRecord<String, String> record) {
        String rawPayload = record.value() == null ? "" : record.value();
        String correlationId = readOrGenerateCorrelationId(record);
        int attemptNo = readAttempt(record);
        String headerEventId = headerAccessor.getString(record.headers(), EventHeaders.EVENT_ID);
        String eventKey = StringUtils.hasText(headerEventId) ? headerEventId : idempotencyKeyResolver.sha256(rawPayload);
        String tenantId = readTenantFromHeaders(record);
        return new ProcessingContext(
            correlationId,
            tenantId,
            eventKey,
            record.key(),
            "UNKNOWN",
            "unknown-subject",
            attemptNo,
            record.topic(),
            record.partition(),
            record.offset(),
            headersToJson(record),
            rawPayload
        );
    }

    private String readOrGenerateCorrelationId(ConsumerRecord<String, String> record) {
        String correlationId = headerAccessor.getString(record.headers(), EventHeaders.CORRELATION_ID);
        if (StringUtils.hasText(correlationId)) {
            return correlationId;
        }
        return UUID.randomUUID().toString();
    }

    private String readTenantFromHeaders(ConsumerRecord<String, String> record) {
        String tenantHeader = headerAccessor.getString(record.headers(), "x-tenant-id");
        if (StringUtils.hasText(tenantHeader)) {
            return tenantHeader;
        }
        return "unknown";
    }

    private int readAttempt(ConsumerRecord<String, String> record) {
        Integer attempt = headerAccessor.getInteger(record.headers(), EventHeaders.ATTEMPT);
        if (attempt == null || attempt < 1) {
            return 1;
        }
        return attempt;
    }

    private void logDecision(ProcessingDecision decision) {
        MDC.put("decision", decision.type().name());
        MDC.put("durationMs", String.valueOf(decision.durationMs()));
        if (StringUtils.hasText(decision.reasonCode())) {
            MDC.put("reasonCode", decision.reasonCode());
        }
        try {
            if (decision.type() == DecisionType.DLQ) {
                LOGGER.warn("Event sent to DLQ");
            } else if (decision.type() == DecisionType.RETRY) {
                LOGGER.warn("Event scheduled for retry");
            } else {
                LOGGER.info("Event decision recorded");
            }
        } finally {
            MDC.remove("decision");
            MDC.remove("durationMs");
            MDC.remove("reasonCode");
        }
    }

    private String headersToJson(ConsumerRecord<String, String> record) {
        Map<String, String> headers = new LinkedHashMap<>();
        for (Header header : record.headers()) {
            byte[] headerValue = header.value();
            headers.put(header.key(), headerValue == null ? "" : new String(headerValue, StandardCharsets.UTF_8));
        }
        try {
            return objectMapper.writeValueAsString(headers);
        } catch (JsonProcessingException exception) {
            return "{}";
        }
    }
}
