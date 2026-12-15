package com.nexus.datalake.policy.service;

import java.time.Clock;
import java.time.LocalDate;

import com.nexus.datalake.policy.domain.Policy;
import com.nexus.datalake.policy.domain.PolicyRepository;
import com.nexus.datalake.policy.domain.PolicyStatus;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Policy use cases (spec §4.3, §4.7). Rules on the API path: premium &gt; 0 and
 * {@code end_date ≥ start_date} (checked by the API layer), and the status lifecycle
 * {@code PENDING → ACTIVE → LAPSED / CANCELLED / EXPIRED} (checked here).
 *
 * <p>Every status change goes through {@link #transition}: from M4 that is where the
 * outbox event is written, in the same transaction (ADR-020).
 */
@Service
@Transactional
public class PolicyService {

    private final PolicyRepository repository;

    private final PolicyOutbox outbox;

    private final Clock clock;

    public PolicyService(PolicyRepository repository, PolicyOutbox outbox, Clock clock) {
        this.repository = repository;
        this.outbox = outbox;
        this.clock = clock;
    }

    public Policy create(NewPolicy data) {
        Policy policy = new Policy(data.customerId(), data.policyType(), data.premiumAmount(),
                data.billingFrequency(), data.startDate(), data.endDate());
        Policy saved = this.repository.saveAndFlush(policy);
        this.outbox.recordCreated(saved);
        return saved;
    }

    @Transactional(readOnly = true)
    public Policy get(long policyId) {
        return this.repository.findByPolicyIdAndDeletedAtIsNull(policyId)
                .orElseThrow(() -> new PolicyNotFoundException(policyId));
    }

    public Policy activate(long policyId) {
        return transition(policyId, PolicyStatus.ACTIVE);
    }

    public Policy lapse(long policyId) {
        return transition(policyId, PolicyStatus.LAPSED);
    }

    public Policy cancel(long policyId) {
        return transition(policyId, PolicyStatus.CANCELLED);
    }

    /**
     * ACTIVE → EXPIRED, only once the cover has ended: {@code end_date} is the last day
     * covered, so a policy can expire from the following day (UTC).
     */
    public Policy expire(long policyId) {
        Policy policy = lockActive(policyId);
        LocalDate today = LocalDate.now(this.clock);
        if (!today.isAfter(policy.getEndDate())) {
            throw new PolicyStateException("Policy " + policyId + " cannot expire before its end date "
                    + policy.getEndDate() + " has passed");
        }
        return apply(policy, PolicyStatus.EXPIRED);
    }

    private Policy transition(long policyId, PolicyStatus target) {
        return apply(lockActive(policyId), target);
    }

    private Policy apply(Policy policy, PolicyStatus target) {
        PolicyStatus current = policy.currentStatus().orElseThrow(() -> new PolicyStateException(
                "Policy " + policy.getPolicyId() + " has an unrecognised status '" + policy.getStatus() + "'"));
        if (!current.canTransitionTo(target)) {
            throw new PolicyStateException(
                    "Policy " + policy.getPolicyId() + " cannot move from " + current + " to " + target);
        }
        policy.changeStatus(target);
        // Flush now, so the trigger-maintained updated_at is read back before returning.
        Policy saved = this.repository.saveAndFlush(policy);
        this.outbox.recordTransition(saved, current, target);
        return saved;
    }

    private Policy lockActive(long policyId) {
        return this.repository.findActiveForUpdate(policyId).orElseThrow(() -> new PolicyNotFoundException(policyId));
    }
}
