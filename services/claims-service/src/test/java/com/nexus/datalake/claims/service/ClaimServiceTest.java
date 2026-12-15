package com.nexus.datalake.claims.service;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;

import com.nexus.datalake.claims.domain.Claim;
import com.nexus.datalake.claims.domain.Claim.Adjuster;
import com.nexus.datalake.claims.domain.ClaimStatus;
import com.nexus.datalake.claims.domain.ClaimStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import org.springframework.dao.DuplicateKeyException;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.HttpStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ClaimServiceTest {

    private static final Instant NOW = Instant.parse("2026-12-11T10:15:00Z");

    private ClaimStore store;

    private ClaimService service;

    @BeforeEach
    void setUp() {
        this.store = mock(ClaimStore.class);
        when(this.store.insert(any(Claim.class))).thenAnswer(invocation -> invocation.getArgument(0));
        this.service = new ClaimService(this.store, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    @Test
    void filingCreatesASubmittedClaimWithHistoryAndNumber() {
        when(this.store.nextClaimNumber(NOW)).thenReturn(4512L);

        Claim claim = this.service.file(newClaim(LocalDate.of(2026, 11, 28)));

        assertThat(claim.claimId()).isEqualTo("CLM-2026-004512");
        assertThat(claim.status()).isEqualTo("SUBMITTED");
        assertThat(claim.statusHistory()).containsExactly(new Claim.StatusChange("SUBMITTED", NOW));
        assertThat(claim.filedAt()).isEqualTo(NOW);
        assertThat(claim.updatedAt()).isEqualTo(NOW);
        assertThat(claim.incidentDate()).isEqualTo("2026-11-28");
        assertThat(claim.approvedAmount()).isNull();
    }

    @Test
    void incidentToday_isAccepted_butAFutureIncidentIs422() {
        when(this.store.nextClaimNumber(NOW)).thenReturn(1L);
        assertThat(this.service.file(newClaim(LocalDate.of(2026, 12, 11))).status()).isEqualTo("SUBMITTED");

        assertThatThrownBy(() -> this.service.file(newClaim(LocalDate.of(2026, 12, 12))))
                .isInstanceOfSatisfying(ClaimRuleException.class,
                        e -> assertThat(e.getStatus()).isEqualTo(HttpStatus.UNPROCESSABLE_CONTENT));
    }

    @Test
    void skipsClaimNumbersAlreadyTakenByTheLegacyPath() {
        when(this.store.nextClaimNumber(NOW)).thenReturn(1L, 2L, 3L);
        when(this.store.insert(any(Claim.class)))
                .thenThrow(new DuplicateKeyException("taken"))
                .thenThrow(new DuplicateKeyException("taken"))
                .thenAnswer(invocation -> invocation.getArgument(0));

        assertThat(this.service.file(newClaim(LocalDate.of(2026, 11, 28))).claimId()).isEqualTo("CLM-2026-000003");
    }

    @Test
    void givesUpAfterTooManyTakenNumbers() {
        when(this.store.nextClaimNumber(NOW)).thenReturn(1L);
        when(this.store.insert(any(Claim.class))).thenThrow(new DuplicateKeyException("taken"));

        assertThatThrownBy(() -> this.service.file(newClaim(LocalDate.of(2026, 11, 28))))
                .isInstanceOf(DuplicateKeyException.class);
        verify(this.store, times(ClaimService.MAX_NUMBERING_ATTEMPTS)).insert(any());
    }

    @Test
    void reviewSetsTheAdjuster() {
        Claim claim = stored("CLM-1", ClaimStatus.SUBMITTED, "4200.00");
        when(this.store.transition(eq("CLM-1"), eq(ClaimStatus.SUBMITTED), eq(ClaimStatus.UNDER_REVIEW), eq(NOW),
                any(Update.class))).thenReturn(Optional.of(claim));
        ArgumentCaptor<Update> update = ArgumentCaptor.forClass(Update.class);

        this.service.review("CLM-1", new Adjuster("ADJ-17", "Sam Lee"));

        verify(this.store).transition(eq("CLM-1"), eq(ClaimStatus.SUBMITTED), eq(ClaimStatus.UNDER_REVIEW), eq(NOW),
                update.capture());
        assertThat(update.getValue().getUpdateObject().get("$set").toString()).contains("ADJ-17");
    }

    @Test
    void approvingMoreThanClaimedIs422() {
        stored("CLM-1", ClaimStatus.UNDER_REVIEW, "4200.00");

        assertThatThrownBy(() -> this.service.approve("CLM-1", new BigDecimal("4200.01")))
                .isInstanceOf(ClaimRuleException.class)
                .hasMessage("approvedAmount 4200.01 exceeds claimAmount 4200.00");
        verify(this.store, never()).transition(any(), any(), any(), any(), any());
    }

    @Test
    void approvingTheFullAmountIsAllowed() {
        Claim claim = stored("CLM-1", ClaimStatus.UNDER_REVIEW, "4200.00");
        when(this.store.transition(eq("CLM-1"), eq(ClaimStatus.UNDER_REVIEW), eq(ClaimStatus.APPROVED), eq(NOW),
                any(Update.class))).thenReturn(Optional.of(claim));

        assertThat(this.service.approve("CLM-1", new BigDecimal("4200.00"))).isSameAs(claim);
    }

    @Test
    void forbiddenTransitionIs409() {
        stored("CLM-1", ClaimStatus.SUBMITTED, "4200.00");

        assertThatThrownBy(() -> this.service.pay("CLM-1"))
                .isInstanceOf(ClaimStateException.class)
                .hasMessage("Claim CLM-1 cannot move from SUBMITTED to PAID");
        assertThatThrownBy(() -> this.service.approve("CLM-1", BigDecimal.ONE))
                .isInstanceOf(ClaimStateException.class);
        assertThatThrownBy(() -> this.service.approve("CLM-1", new BigDecimal("5000.00")))
                .isInstanceOf(ClaimStateException.class);
    }

    @Test
    void concurrentChangeIs409() {
        stored("CLM-1", ClaimStatus.UNDER_REVIEW, "4200.00");
        when(this.store.transition(any(), any(), any(), any(), any())).thenReturn(Optional.empty());

        assertThatThrownBy(() -> this.service.reject("CLM-1"))
                .isInstanceOf(ClaimStateException.class)
                .hasMessageContaining("changed by another request");
    }

    @Test
    void unknownClaimIs404AndUnknownStatusIs409() {
        when(this.store.findByClaimId("CLM-X")).thenReturn(Optional.empty());
        assertThatThrownBy(() -> this.service.get("CLM-X")).isInstanceOf(ClaimNotFoundException.class);

        when(this.store.findByClaimId("CLM-L")).thenReturn(Optional.of(new Claim(null, "CLM-L", 1L, 2L, "THEFT",
                "2026-01-01", NOW, BigDecimal.TEN, null, "ESCALATED", List.of(), null, List.of(), NOW)));
        assertThatThrownBy(() -> this.service.pay("CLM-L")).hasMessage("Claim CLM-L has an unrecognised status 'ESCALATED'");
    }

    private Claim stored(String claimId, ClaimStatus status, String claimAmount) {
        Claim claim = new Claim(null, claimId, 501L, 9012L, "COLLISION", "2026-11-28", NOW,
                new BigDecimal(claimAmount), null, status.name(), List.of(), null, List.of(), NOW);
        when(this.store.findByClaimId(claimId)).thenReturn(Optional.of(claim));
        return claim;
    }

    private static NewClaim newClaim(LocalDate incidentDate) {
        return new NewClaim(501L, 9012L, "COLLISION", incidentDate, new BigDecimal("4200.00"), List.of());
    }
}
