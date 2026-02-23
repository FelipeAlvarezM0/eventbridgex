package com.felipealvarez.platform.eventbridgex;

import com.felipealvarez.platform.eventbridgex.config.EventBridgeProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableConfigurationProperties(EventBridgeProperties.class)
@EnableScheduling
public class EventBridgeXApplication {

    public static void main(String[] args) {
        SpringApplication.run(EventBridgeXApplication.class, args);
    }
}
