package com.felipealvarez.platform.eventbridgex.persistence;

import java.time.Instant;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, ProcessedEventId> {

    @Modifying
    @Query(
        value = """
            INSERT INTO processed_events (tenant_id, idempotency_key, status, created_at, updated_at)
            VALUES (:tenantId, :eventKey, 'IN_PROGRESS', now(), now())
            ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
            """,
        nativeQuery = true
    )
    int insertInProgress(@Param("tenantId") String tenantId, @Param("eventKey") String eventKey);

    @Modifying
    @Query(
        value = """
            UPDATE processed_events
            SET status = 'IN_PROGRESS', updated_at = now(), last_error = NULL
            WHERE tenant_id = :tenantId
              AND idempotency_key = :eventKey
              AND status = 'FAILED'
            """,
        nativeQuery = true
    )
    int recoverFailedToInProgress(@Param("tenantId") String tenantId, @Param("eventKey") String eventKey);

    @Modifying
    @Query(
        value = """
            UPDATE processed_events
            SET updated_at = now(), last_error = NULL
            WHERE tenant_id = :tenantId
              AND idempotency_key = :eventKey
              AND status = 'IN_PROGRESS'
              AND updated_at <= :staleBefore
            """,
        nativeQuery = true
    )
    int stealStaleInProgress(
        @Param("tenantId") String tenantId,
        @Param("eventKey") String eventKey,
        @Param("staleBefore") Instant staleBefore
    );

    @Modifying
    @Query(
        value = """
            UPDATE processed_events
            SET status = 'SUCCEEDED', processed_at = now(), updated_at = now(), last_error = NULL
            WHERE tenant_id = :tenantId
              AND idempotency_key = :eventKey
              AND status = 'IN_PROGRESS'
            """,
        nativeQuery = true
    )
    int markSucceeded(@Param("tenantId") String tenantId, @Param("eventKey") String eventKey);

    @Modifying
    @Query(
        value = """
            UPDATE processed_events
            SET status = 'FAILED', updated_at = now(), last_error = :lastError
            WHERE tenant_id = :tenantId
              AND idempotency_key = :eventKey
              AND status = 'IN_PROGRESS'
            """,
        nativeQuery = true
    )
    int markFailed(
        @Param("tenantId") String tenantId,
        @Param("eventKey") String eventKey,
        @Param("lastError") String lastError
    );

    @Query(
        value = """
            SELECT EXISTS (
                SELECT 1
                FROM processed_events
                WHERE tenant_id = :tenantId
                  AND idempotency_key = :idempotencyKey
                  AND status = :status
            )
            """,
        nativeQuery = true
    )
    boolean existsByTenantAndEventKeyAndStatus(
        @Param("tenantId") String tenantId,
        @Param("idempotencyKey") String idempotencyKey,
        @Param("status") String status
    );
}
