package com.felipealvarez.platform.eventbridgex.observability;

import com.felipealvarez.platform.eventbridgex.config.EventBridgeProperties;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class KafkaLagMetricsRefresher {

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaLagMetricsRefresher.class);
    private static final int ADMIN_TIMEOUT_SECONDS = 10;

    private final KafkaAdmin kafkaAdmin;
    private final EventBridgeProperties properties;
    private final AtomicLong lag = new AtomicLong(0L);

    public KafkaLagMetricsRefresher(KafkaAdmin kafkaAdmin, EventBridgeProperties properties, MeterRegistry meterRegistry) {
        this.kafkaAdmin = kafkaAdmin;
        this.properties = properties;
        Gauge.builder("kafka_lag", lag, AtomicLong::get).register(meterRegistry);
    }

    @Scheduled(fixedDelayString = "${eventbridgex.observability.lag-refresh-ms:15000}")
    public void refreshLag() {
        try (AdminClient adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            Map<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata> committed = adminClient
                .listConsumerGroupOffsets(properties.getKafka().getConsumerGroup())
                .partitionsToOffsetAndMetadata()
                .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            Map<TopicPartition, OffsetSpec> latestQueries = new HashMap<>();
            for (TopicPartition partition : committed.keySet()) {
                latestQueries.put(partition, OffsetSpec.latest());
            }
            if (latestQueries.isEmpty()) {
                lag.set(0L);
                return;
            }

            ListOffsetsResult offsetsResult = adminClient.listOffsets(latestQueries);
            long totalLag = 0L;
            for (Map.Entry<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata> entry : committed.entrySet()) {
                long latest = offsetsResult.partitionResult(entry.getKey()).get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS).offset();
                totalLag += Math.max(0L, latest - entry.getValue().offset());
            }
            lag.set(totalLag);
        } catch (Exception exception) {
            LOGGER.debug("Kafka lag refresh failed", exception);
        }
    }
}
