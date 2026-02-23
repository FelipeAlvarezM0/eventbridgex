package com.felipealvarez.platform.eventbridgex.api;

import com.felipealvarez.platform.eventbridgex.config.EventBridgeProperties;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.stereotype.Component;

@Component
public class AdminRateLimiter {

    private final EventBridgeProperties properties;
    private final ConcurrentHashMap<String, Window> windows = new ConcurrentHashMap<>();

    public AdminRateLimiter(EventBridgeProperties properties) {
        this.properties = properties;
    }

    public boolean allow(String identity) {
        long currentMinute = Instant.now().getEpochSecond() / 60;
        Window window = windows.compute(identity, (key, existing) -> {
            if (existing == null || existing.minute != currentMinute) {
                return new Window(currentMinute);
            }
            return existing;
        });
        return window.count.incrementAndGet() <= properties.getAdmin().getRateLimitPerMinute();
    }

    private static final class Window {
        private final long minute;
        private final AtomicInteger count = new AtomicInteger();

        private Window(long minute) {
            this.minute = minute;
        }
    }
}
