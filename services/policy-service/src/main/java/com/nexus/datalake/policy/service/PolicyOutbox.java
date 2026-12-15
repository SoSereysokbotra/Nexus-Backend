package com.nexus.datalake.policy.service;

import java.time.Clock;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import com.nexus.datalake.policy.domain.OutboxEvent;
import com.nexus.datalake.policy.domain.OutboxEventRepository;
import com.nexus.datalake.policy.domain.Policy;
import com.nexus.datalake.policy.domain.PolicyStatus;
import io.micrometer.core.instrument.MeterRegistry;
import tools.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Component;

/**
 * Records policy domain events in the transactional outbox (spec §4.3, ADR-020). Callers invoke
 * this inside the same database transaction that persists the policy mutation so neither commits
 * without the other.
 */
@Component
public class PolicyOutbox {

    public static final String AGGREGATE_TYPE = "Policy";

    public static final int EVENT_VERSION = 1;

    private final OutboxEventRepository repository;

    private final ObjectMapper objectMapper;

    private final MeterRegistry meterRegistry;

    private final Clock clock;

    public PolicyOutbox(OutboxEventRepository repository, ObjectMapper objectMapper, MeterRegistry meterRegistry,
            Clock clock) {
        this.repository = repository;
        this.objectMapper = objectMapper;
        this.meterRegistry = meterRegistry;
        this.clock = clock;
    }

    public OutboxEvent recordCreated(Policy policy) {
        return save(policy, "PolicyCreated", null, PolicyStatus.PENDING, policy.getStartDate());
    }

    public OutboxEvent recordTransition(Policy policy, PolicyStatus oldStatus, PolicyStatus newStatus) {
        String eventType = switch (newStatus) {
            case ACTIVE -> "PolicyActivated";
            case LAPSED -> "PolicyLapsed";
            case CANCELLED -> "PolicyCancelled";
            case EXPIRED -> "PolicyExpired";
            case PENDING -> throw new IllegalArgumentException("Unexpected transition target PENDING");
        };
        return save(policy, eventType, oldStatus.name(), newStatus, LocalDate.now(this.clock));
    }

    private OutboxEvent save(Policy policy, String eventType, String oldStatus, PolicyStatus newStatus,
            LocalDate effectiveDate) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("policyId", policy.getPolicyId());
        body.put("customerId", policy.getCustomerId());
        body.put("policyNumber", policy.getPolicyNumber());
        body.put("policyType", policy.getPolicyType());
        body.put("premiumAmount", policy.getPremiumAmount());
        body.put("billingFrequency", policy.getBillingFrequency());
        body.put("startDate", policy.getStartDate().toString());
        body.put("endDate", policy.getEndDate().toString());
        body.put("oldStatus", oldStatus);
        body.put("newStatus", newStatus.name());
        body.put("effectiveDate", effectiveDate.toString());

        OutboxEvent event = new OutboxEvent(
                UUID.randomUUID(),
                AGGREGATE_TYPE,
                String.valueOf(policy.getPolicyId()),
                eventType,
                EVENT_VERSION,
                this.objectMapper.writeValueAsString(body),
                this.clock.instant());
        OutboxEvent saved = this.repository.save(event);
        this.meterRegistry.counter("edl.outbox.events", "event_type", eventType).increment();
        return saved;
    }
}
