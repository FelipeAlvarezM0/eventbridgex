package com.felipealvarez.platform.eventbridgex.persistence;

import com.felipealvarez.platform.eventbridgex.processing.AttemptStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "processing_attempts")
public class ProcessingAttempt {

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

    @Column(name = "attempt_no", nullable = false)
    private int attemptNo;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private AttemptStatus status;

    @Column(name = "reason_code", length = 120)
    private String reasonCode;

    @Column(name = "error_message", length = 2000)
    private String errorMessage;

    @Column(name = "duration_ms", nullable = false)
    private int durationMs;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    protected ProcessingAttempt() {
    }

    public ProcessingAttempt(
        String tenantId,
        String eventKey,
        String type,
        String subject,
        int attemptNo,
        AttemptStatus status,
        String reasonCode,
        String errorMessage,
        int durationMs
    ) {
        this.id = UUID.randomUUID();
        this.tenantId = tenantId;
        this.eventKey = eventKey;
        this.type = type;
        this.subject = subject;
        this.attemptNo = attemptNo;
        this.status = status;
        this.reasonCode = reasonCode;
        this.errorMessage = errorMessage;
        this.durationMs = durationMs;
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

    public int getAttemptNo() {
        return attemptNo;
    }

    public AttemptStatus getStatus() {
        return status;
    }

    public String getReasonCode() {
        return reasonCode;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    public int getDurationMs() {
        return durationMs;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
