package com.nexus.datalake.claims.service;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;

import com.nexus.datalake.claims.domain.Claim;
import com.nexus.datalake.claims.domain.Claim.Adjuster;
import com.nexus.datalake.claims.domain.Claim.ClaimDocument;
import com.nexus.datalake.claims.domain.Claim.StatusChange;
import com.nexus.datalake.claims.domain.ClaimStatus;
import com.nexus.datalake.claims.domain.ClaimStore;
import org.bson.types.Decimal128;

import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Service;

/**
 * Claim use cases (spec §4.5, §4.7). Rules on the API path:
 * <ul>
 * <li>claim amount &gt; 0 (API layer) and the incident is not in the future (CLM-001, CLM-003)</li>
 * <li>lifecycle {@code SUBMITTED → UNDER_REVIEW → (APPROVED → PAID) | REJECTED}; other
 * transitions are 409</li>
 * <li>{@code approved_amount ≤ claim_amount} (CLM-002), else 422</li>
 * <li>every transition appends to {@code status_history} (so CLM-004 holds on this path)</li>
 * </ul>
 */
@Service
public class ClaimService {

    /** Attempts to find a free claim number when the legacy path has used some (§4.6.8). */
    static final int MAX_NUMBERING_ATTEMPTS = 5;

    private final ClaimStore store;

    private final Clock clock;

    public ClaimService(ClaimStore store, Clock clock) {
        this.store = store;
        this.clock = clock;
    }

    public Claim file(NewClaim data) {
        Instant now = Instant.now(this.clock);
        LocalDate today = LocalDate.ofInstant(now, ZoneOffset.UTC);
        if (data.incidentDate().isAfter(today)) {
            throw new ClaimRuleException("incidentDate " + data.incidentDate() + " is in the future");
        }
        List<ClaimDocument> documents = data.documents() == null ? List.of() : List.copyOf(data.documents());
        for (int attempt = 1; ; attempt++) {
            String claimId = "CLM-%d-%06d".formatted(today.getYear(), this.store.nextClaimNumber(now));
            Claim claim = new Claim(null, claimId, data.customerId(), data.policyId(), data.claimType(),
                    data.incidentDate().toString(), now, data.claimAmount(), null, ClaimStatus.SUBMITTED.name(),
                    List.of(new StatusChange(ClaimStatus.SUBMITTED.name(), now)), null, documents, now);
            try {
                return this.store.insert(claim);
            }
            catch (DuplicateKeyException taken) {
                // A legacy-path document already uses this number; take the next one.
                if (attempt == MAX_NUMBERING_ATTEMPTS) {
                    throw taken;
                }
            }
        }
    }

    public Claim get(String claimId) {
        return this.store.findByClaimId(claimId).orElseThrow(() -> new ClaimNotFoundException(claimId));
    }

    public Claim review(String claimId, Adjuster adjuster) {
        return transition(claimId, ClaimStatus.UNDER_REVIEW, new Update().set("adjuster", adjuster));
    }

    public Claim approve(String claimId, BigDecimal approvedAmount) {
        Claim claim = get(claimId);
        ClaimStatus current = requireTransition(claim, ClaimStatus.APPROVED);
        if (claim.claimAmount() != null && approvedAmount.compareTo(claim.claimAmount()) > 0) {
            throw new ClaimRuleException("approvedAmount " + approvedAmount.toPlainString()
                    + " exceeds claimAmount " + claim.claimAmount().toPlainString());
        }
        return applyTransition(claim, current, ClaimStatus.APPROVED,
                new Update().set("approved_amount", new Decimal128(approvedAmount)));
    }

    public Claim reject(String claimId) {
        return transition(claimId, ClaimStatus.REJECTED, new Update());
    }

    public Claim pay(String claimId) {
        return transition(claimId, ClaimStatus.PAID, new Update());
    }

    private Claim transition(String claimId, ClaimStatus target, Update extra) {
        Claim claim = get(claimId);
        ClaimStatus current = requireTransition(claim, target);
        return applyTransition(claim, current, target, extra);
    }

    private ClaimStatus requireTransition(Claim claim, ClaimStatus target) {
        ClaimStatus current = ClaimStatus.fromStored(claim.status()).orElseThrow(() -> new ClaimStateException(
                "Claim " + claim.claimId() + " has an unrecognised status '" + claim.status() + "'"));
        if (!current.canTransitionTo(target)) {
            throw new ClaimStateException("Claim " + claim.claimId() + " cannot move from " + current + " to " + target);
        }
        return current;
    }

    private Claim applyTransition(Claim claim, ClaimStatus current, ClaimStatus target, Update extra) {
        return this.store.transition(claim.claimId(), current, target, Instant.now(this.clock), extra)
                .orElseThrow(() -> new ClaimStateException(
                        "Claim " + claim.claimId() + " was changed by another request; it is no longer " + current));
    }
}
