package com.felipealvarez.platform.eventbridgex.persistence;

import java.util.List;
import java.util.UUID;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

public interface DlqEventRepository extends JpaRepository<DlqEvent, UUID> {

    List<DlqEvent> findAllByOrderByCreatedAtDesc(Pageable pageable);

    long countByEventKey(String eventKey);
}
