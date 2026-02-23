package com.felipealvarez.platform.eventbridgex.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaInfrastructureConfig {

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> eventBridgeKafkaListenerContainerFactory(
        ConsumerFactory<String, String> consumerFactory,
        EventBridgeProperties properties
    ) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(properties.getKafka().getConcurrency());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    @Bean
    public NewTopic eventBridgeMainTopic(EventBridgeProperties properties) {
        return TopicBuilder.name(properties.getKafka().getMainTopic())
            .partitions(3)
            .replicas(1)
            .build();
    }

    @Bean
    public NewTopic eventBridgeRetryTopic(EventBridgeProperties properties) {
        return TopicBuilder.name(properties.getKafka().getRetryTopic())
            .partitions(3)
            .replicas(1)
            .build();
    }

    @Bean
    public NewTopic eventBridgeDlqTopic(EventBridgeProperties properties) {
        return TopicBuilder.name(properties.getKafka().getDlqTopic())
            .partitions(3)
            .replicas(1)
            .build();
    }
}
