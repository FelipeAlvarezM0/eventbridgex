package com.felipealvarez.platform.eventbridgex.config;

import com.felipealvarez.platform.eventbridgex.core.application.port.in.ProcessEventUseCase;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.AuditPort;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.BusinessHandlerPort;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.DlqStorePort;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.ErrorClassifierPort;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.EventRoutingPort;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.IdempotencyPort;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.MetricsPort;
import com.felipealvarez.platform.eventbridgex.core.application.port.out.RetryDelayPort;
import com.felipealvarez.platform.eventbridgex.core.application.service.ProcessEventService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class UseCaseConfig {

    @Bean
    public ProcessEventUseCase processEventUseCase(
        IdempotencyPort idempotencyPort,
        BusinessHandlerPort businessHandlerPort,
        ErrorClassifierPort errorClassifierPort,
        RetryDelayPort retryDelayPort,
        EventRoutingPort eventRoutingPort,
        AuditPort auditPort,
        DlqStorePort dlqStorePort,
        MetricsPort metricsPort
    ) {
        return new ProcessEventService(
            idempotencyPort,
            businessHandlerPort,
            errorClassifierPort,
            retryDelayPort,
            eventRoutingPort,
            auditPort,
            dlqStorePort,
            metricsPort
        );
    }
}
