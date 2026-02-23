package com.felipealvarez.platform.eventbridgex.api;

import com.felipealvarez.platform.eventbridgex.config.EventBridgeProperties;
import com.felipealvarez.platform.eventbridgex.kafka.producer.EventPublisher;
import com.felipealvarez.platform.eventbridgex.persistence.DlqEvent;
import com.felipealvarez.platform.eventbridgex.persistence.DlqEventRepository;
import com.felipealvarez.platform.eventbridgex.persistence.ProcessedEventRepository;
import com.felipealvarez.platform.eventbridgex.persistence.ProcessedEventStatus;
import jakarta.validation.Valid;
import jakarta.servlet.http.HttpServletRequest;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.springframework.data.domain.PageRequest;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;

@RestController
@RequestMapping("/v1/admin/dlq")
public class AdminDlqController {

    private static final int MIN_LIMIT = 1;
    private static final int MAX_LIMIT = 500;

    private final DlqEventRepository repository;
    private final ProcessedEventRepository processedEventRepository;
    private final EventPublisher eventPublisher;
    private final EventBridgeProperties properties;
    private final AdminRateLimiter rateLimiter;

    public AdminDlqController(
        DlqEventRepository repository,
        ProcessedEventRepository processedEventRepository,
        EventPublisher eventPublisher,
        EventBridgeProperties properties,
        AdminRateLimiter rateLimiter
    ) {
        this.repository = repository;
        this.processedEventRepository = processedEventRepository;
        this.eventPublisher = eventPublisher;
        this.properties = properties;
        this.rateLimiter = rateLimiter;
    }

    @GetMapping
    public List<DlqEventResponse> listDlq(
        @RequestHeader("X-Admin-Token") String adminToken,
        @RequestParam(defaultValue = "50") int limit,
        HttpServletRequest request
    ) {
        authorize(adminToken, request);
        int boundedLimit = Math.min(MAX_LIMIT, Math.max(MIN_LIMIT, limit));
        return repository.findAllByOrderByCreatedAtDesc(PageRequest.of(0, boundedLimit))
            .stream()
            .map(this::toResponse)
            .toList();
    }

    @PostMapping("/retry")
    public Map<String, Object> retryDlq(
        @RequestHeader("X-Admin-Token") String adminToken,
        @Valid @RequestBody AdminDlqRetryRequest request,
        HttpServletRequest httpServletRequest
    ) {
        authorize(adminToken, httpServletRequest);
        List<DlqEvent> events = repository.findAllById(request.ids());
        int reEnqueued = 0;
        List<String> skippedInProgress = new ArrayList<>();
        for (DlqEvent event : events) {
            boolean inProgress = processedEventRepository.existsByTenantAndEventKeyAndStatus(
                event.getTenantId(),
                event.getEventKey(),
                ProcessedEventStatus.IN_PROGRESS.name()
            );
            if (inProgress) {
                skippedInProgress.add(event.getEventKey());
                continue;
            }
            eventPublisher.publishMainFromDlq(event.getPayload(), event.getTenantId(), event.getEventKey());
            reEnqueued++;
        }
        return Map.of(
            "requested", request.ids().size(),
            "reEnqueued", reEnqueued,
            "skippedInProgress", skippedInProgress.size()
        );
    }

    private DlqEventResponse toResponse(DlqEvent event) {
        return new DlqEventResponse(
            event.getId(),
            event.getTenantId(),
            event.getEventKey(),
            event.getType(),
            event.getSubject(),
            event.getSourceTopic(),
            event.getAttemptNo(),
            event.getReasonCode(),
            event.getErrorMessage(),
            event.getCreatedAt()
        );
    }

    private void authorize(String adminToken, HttpServletRequest request) {
        String identity = request.getRemoteAddr() == null ? "unknown" : request.getRemoteAddr();
        if (!rateLimiter.allow(identity)) {
            throw new ResponseStatusException(HttpStatus.TOO_MANY_REQUESTS, "Admin rate limit exceeded");
        }
        if (!Objects.equals(adminToken, properties.getAdminToken())) {
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Invalid admin token");
        }
    }
}
