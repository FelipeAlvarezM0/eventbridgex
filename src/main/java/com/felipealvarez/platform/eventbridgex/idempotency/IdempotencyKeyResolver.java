package com.felipealvarez.platform.eventbridgex.idempotency;

import com.felipealvarez.platform.eventbridgex.processing.EventEnvelope;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

@Component
public class IdempotencyKeyResolver {

    public String resolve(String headerEventId, EventEnvelope envelope, String rawPayload) {
        if (StringUtils.hasText(headerEventId)) {
            return headerEventId.trim();
        }
        if (StringUtils.hasText(envelope.eventId())) {
            return envelope.eventId().trim();
        }
        return sha256(rawPayload);
    }

    public String sha256(String value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hashBytes = digest.digest(value.getBytes(StandardCharsets.UTF_8));
            StringBuilder builder = new StringBuilder(hashBytes.length * 2);
            for (byte hashByte : hashBytes) {
                builder.append(String.format("%02x", hashByte));
            }
            return builder.toString();
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 algorithm is unavailable", exception);
        }
    }
}
