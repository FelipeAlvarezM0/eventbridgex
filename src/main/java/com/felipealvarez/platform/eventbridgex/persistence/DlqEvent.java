package com.felipealvarez.platform.eventbridgex.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

@Entity
@Table(name = "dlq_events")
public class DlqEvent {

    @Id
    private UUID id;

    @Column(name = "tenant_id", nullable = false, length = 255)
    private String tenantId;

    @Column(name = "event_key", nullable = false, length = 255)
    private String eventKey;

    @Column(name = "type", nullable = false, length = 120)
    private String type;

    @Column(name = "subject", nullable = false, length = 255)
    private String subject;

    @Column(name = "payload", nullable = false, columnDefinition = "jsonb")
    @JdbcTypeCode(SqlTypes.JSON)
    private String payload;

    @Column(name = "headers_json", nullable = false, columnDefinition = "jsonb")
    @JdbcTypeCode(SqlTypes.JSON)
    private String headersJson;

    @Column(name = "source_topic", nullable = false, length = 255)
    private String sourceTopic;

    @Column(name = "attempt_no", nullable = false)
    private int attemptNo;

    @Column(name = "reason_code", nullable = false, length = 120)
    private String reasonCode;

    @Column(name = "error_message", length = 2000)
    private String errorMessage;

    @Column(name = "stack_trace", length = 5000)
    private String stackTrace;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected DlqEvent() {
    }

    public DlqEvent(
        String tenantId,
        String eventKey,
        String type,
        String subject,
        String payload,
        String headersJson,
        String sourceTopic,
        int attemptNo,
        String reasonCode,
        String errorMessage,
        String stackTrace
    ) {
        this.id = UUID.randomUUID();
        this.tenantId = tenantId;
        this.eventKey = eventKey;
        this.type = type;
        this.subject = subject;
        this.payload = payload;
        this.headersJson = headersJson;
        this.sourceTopic = sourceTopic;
        this.attemptNo = attemptNo;
        this.reasonCode = reasonCode;
        this.errorMessage = errorMessage;
        this.stackTrace = stackTrace;
    }

    @PrePersist
    void prePersist() {
        if (createdAt == null) {
            createdAt = Instant.now();
        }
    }

    public UUID getId() {
        return id;
    }

    public String getTenantId() {
        return tenantId;
    }

    public String getEventKey() {
        return eventKey;
    }

    public String getType() {
        return type;
    }

    public String getSubject() {
        return subject;
    }

    public String getPayload() {
        return payload;
    }

    public String getReasonCode() {
        return reasonCode;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public int getAttemptNo() {
        return attemptNo;
    }

    public String getHeadersJson() {
        return headersJson;
    }

    public String getSourceTopic() {
        return sourceTopic;
    }

    public String getStackTrace() {
        return stackTrace;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
