package com.felipealvarez.platform.eventbridgex.persistence;

import java.util.List;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessingAttemptRepository extends JpaRepository<ProcessingAttempt, UUID> {

    List<ProcessingAttempt> findByEventKeyOrderByCreatedAtAsc(String eventKey);
}
