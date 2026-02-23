package com.felipealvarez.platform.eventbridgex.observability;

import com.felipealvarez.platform.eventbridgex.processing.ProcessingContext;
import java.util.HashMap;
import java.util.Map;
import org.slf4j.MDC;

public class ProcessingLogContext implements AutoCloseable {

    private final Map<String, String> previousValues = new HashMap<>();

    private ProcessingLogContext() {
    }

    public static ProcessingLogContext open(ProcessingContext context) {
        ProcessingLogContext scope = new ProcessingLogContext();
        scope.put("correlationId", context.correlationId());
        scope.put("tenantId", context.tenantId());
        scope.put("eventKey", context.eventKey());
        scope.put("kafkaKey", context.kafkaKey() == null ? "null" : context.kafkaKey());
        scope.put("type", context.type());
        scope.put("subject", context.subject());
        scope.put("attemptNo", String.valueOf(context.attemptNo()));
        scope.put("sourceTopic", context.sourceTopic());
        scope.put("partition", String.valueOf(context.partition()));
        scope.put("offset", String.valueOf(context.offset()));
        return scope;
    }

    public void put(String key, String value) {
        previousValues.put(key, MDC.get(key));
        MDC.put(key, value);
    }

    @Override
    public void close() {
        for (Map.Entry<String, String> entry : previousValues.entrySet()) {
            if (entry.getValue() == null) {
                MDC.remove(entry.getKey());
            } else {
                MDC.put(entry.getKey(), entry.getValue());
            }
        }
    }
}
