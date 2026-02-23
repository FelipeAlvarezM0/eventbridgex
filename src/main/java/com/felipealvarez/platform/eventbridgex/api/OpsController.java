package com.felipealvarez.platform.eventbridgex.api;

import java.util.Map;
import org.springframework.boot.actuate.health.HealthComponent;
import org.springframework.boot.actuate.health.HealthEndpoint;
import org.springframework.boot.availability.ApplicationAvailability;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class OpsController {

    private final HealthEndpoint healthEndpoint;
    private final ApplicationAvailability applicationAvailability;
    private final ObjectProvider<PrometheusMeterRegistry> prometheusMeterRegistryProvider;

    public OpsController(
        HealthEndpoint healthEndpoint,
        ApplicationAvailability applicationAvailability,
        ObjectProvider<PrometheusMeterRegistry> prometheusMeterRegistryProvider
    ) {
        this.healthEndpoint = healthEndpoint;
        this.applicationAvailability = applicationAvailability;
        this.prometheusMeterRegistryProvider = prometheusMeterRegistryProvider;
    }

    @GetMapping("/health")
    public Map<String, String> health() {
        HealthComponent healthComponent = healthEndpoint.health();
        return Map.of("status", healthComponent.getStatus().getCode());
    }

    @GetMapping("/ready")
    public Map<String, String> ready() {
        ReadinessState state = applicationAvailability.getReadinessState();
        String status = state == ReadinessState.ACCEPTING_TRAFFIC ? "UP" : "OUT_OF_SERVICE";
        return Map.of("status", status, "readiness", state.name());
    }

    @GetMapping(value = "/metrics", produces = MediaType.TEXT_PLAIN_VALUE)
    public String metrics() {
        PrometheusMeterRegistry prometheusMeterRegistry = prometheusMeterRegistryProvider.getIfAvailable();
        if (prometheusMeterRegistry == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Prometheus endpoint is not available");
        }
        return prometheusMeterRegistry.scrape();
    }
}
