package com.nexus.datalake.dataapi.service;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.nexus.datalake.common.security.ApiKeyRole;
import com.nexus.datalake.dataapi.cache.GoldCache;
import com.nexus.datalake.dataapi.domain.Exclusion;
import com.nexus.datalake.dataapi.domain.FreshnessPolicy;
import com.nexus.datalake.dataapi.domain.Money;
import com.nexus.datalake.dataapi.domain.Paging;
import com.nexus.datalake.dataapi.domain.SortOrder;
import com.nexus.datalake.dataapi.error.BadFilterException;
import com.nexus.datalake.dataapi.error.DataApiException;
import com.nexus.datalake.dataapi.error.UnavailableException;
import com.nexus.datalake.dataapi.repository.GoldRepository;
import com.nexus.datalake.dataapi.repository.GoldRepository.BucketTotal;
import com.nexus.datalake.dataapi.repository.GoldRepository.ClaimOutcome;
import com.nexus.datalake.dataapi.repository.GoldRepository.ClaimsRow;
import com.nexus.datalake.dataapi.repository.GoldRepository.Customer360Row;
import com.nexus.datalake.dataapi.repository.GoldRepository.DelinquencyRow;
import com.nexus.datalake.dataapi.repository.GoldRepository.RevenueRow;
import com.nexus.datalake.dataapi.repository.GoldSnapshot;
import com.nexus.datalake.dataapi.repository.MetaRepository;
import com.nexus.datalake.dataapi.repository.PiiRepository;
import com.nexus.datalake.dataapi.view.ClaimsView;
import com.nexus.datalake.dataapi.view.CustomerView;
import com.nexus.datalake.dataapi.view.DelinquencyView;
import com.nexus.datalake.dataapi.view.RevenueView;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.dao.QueryTimeoutException;
import org.springframework.http.HttpStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** The Gold answers: filters, totals, freshness, the cache's fallback and the PII path. */
class GoldServicesTest {

    static final Instant NOW = Instant.parse("2026-12-17T10:00:00Z");

    static final Instant PUBLISHED = Instant.parse("2026-12-17T02:05:00Z");

    final GoldRepository gold = mock(GoldRepository.class);

    final MetaRepository meta = mock(MetaRepository.class);

    final PiiRepository pii = mock(PiiRepository.class);

    final Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);

    final GoldCache cache = new GoldCache(Duration.ofHours(24), 100);

    GoldSupport support;

    @BeforeEach
    void setUp() {
        this.support = new GoldSupport(this.gold, this.meta, new FreshnessPolicy(Duration.ofHours(48)), this.clock);
        when(this.meta.exclusions()).thenReturn(Map.of("monthly_revenue_v2", Map.of("excluded_payments", 4L),
                "claims_analytics", Map.of("orphan_claims", 2L)));
    }

    static GoldSnapshot snapshot(String dataset, Instant committed) {
        return new GoldSnapshot(dataset, "7001", committed, LocalDate.parse("2026-12-17"), 10L);
    }

    void published(String dataset, Instant committed) {
        when(this.gold.snapshot(dataset)).thenReturn(Optional.of(snapshot(dataset, committed)));
    }

    // ---- revenue ----

    static RevenueRow revenue(String month, String type, String gross, String refunds) {
        BigDecimal g = new BigDecimal(gross);
        BigDecimal r = new BigDecimal(refunds);
        return new RevenueRow(LocalDate.parse(month), type, 10, g, r, g.subtract(r));
    }

    @Test
    void revenueTotalsAddUpExactlyTheRowsReturned() {
        published("monthly_revenue_v2", PUBLISHED);
        when(this.gold.revenue(LocalDate.parse("2026-01-01"), null, "AUTO")).thenReturn(List.of(
                revenue("2026-01-01", "AUTO", "100.10", "0.10"), revenue("2026-02-01", "AUTO", "200.20", "20.00")));
        RevenueView answer = new RevenueService(this.gold, this.support, this.cache).monthly("2026-01-01", null, "AUTO");
        assertThat(answer.items()).hasSize(2);
        assertThat(answer.items().getFirst().grossRevenue()).isEqualTo(new Money("100.10", "USD"));
        assertThat(answer.totals()).isEqualTo(new RevenueView.Totals(LocalDate.parse("2026-01-01"),
                LocalDate.parse("2026-02-01"), 2, 20, new Money("300.30", "USD"), new Money("20.10", "USD"),
                new Money("280.20", "USD")));
        assertThat(answer.exclusions()).extracting(Exclusion::label).containsExactly("excluded_payments");
        assertThat(answer.freshness().snapshotId()).isEqualTo("7001");
        assertThat(answer.freshness().stale()).isFalse();
    }

    @Test
    void revenueWithNoRowsStillHasARange() {
        published("monthly_revenue_v2", PUBLISHED);
        RevenueView answer = new RevenueService(this.gold, this.support, this.cache).monthly(null, null, null);
        assertThat(answer.totals().from()).isEqualTo(LocalDate.parse("2026-12-01"));
        assertThat(answer.totals().monthCount()).isZero();
        assertThat(answer.totals().netRevenue()).isEqualTo(new Money("0.00", "USD"));
    }

    @Test
    void revenueRejectsAWrongFilterBeforeAskingTrino() {
        RevenueService service = new RevenueService(this.gold, this.support, this.cache);
        assertThatThrownBy(() -> service.monthly("2026-03-01", "2026-01-01", null))
                .isInstanceOfSatisfying(BadFilterException.class, e -> assertThat(e.getField()).isEqualTo("to"));
        assertThatThrownBy(() -> service.monthly(null, null, "BOAT"))
                .isInstanceOfSatisfying(BadFilterException.class, e -> assertThat(e.getField()).isEqualTo("policyType"));
        verify(this.gold, never()).revenue(any(), any(), any());
    }

    @Test
    void anOldSnapshotIsMarkedStale() {
        published("monthly_revenue_v2", NOW.minus(Duration.ofDays(3)));
        RevenueView answer = new RevenueService(this.gold, this.support, this.cache).monthly(null, null, null);
        assertThat(answer.freshness().stale()).isTrue();
    }

    @Test
    void whenTrinoFailsTheLastGoodAnswerIsServedStaleOnlyAfterTheCacheExpires() {
        GoldCache shortLived = new GoldCache(Duration.ZERO, 100);
        published("monthly_revenue_v2", PUBLISHED);
        when(this.gold.revenue(null, null, null)).thenReturn(List.of(revenue("2026-01-01", "AUTO", "1", "0")))
                .thenThrow(new QueryTimeoutException("Trino is down"));
        RevenueService service = new RevenueService(this.gold, this.support, shortLived);
        assertThat(service.monthly(null, null, null).freshness().stale()).isFalse();
        RevenueView fallback = service.monthly(null, null, null);
        assertThat(fallback.freshness().stale()).isTrue();
        assertThat(fallback.freshness().staleReason()).isEqualTo(FreshnessPolicy.FALLBACK_REASON);
        assertThat(fallback.items()).hasSize(1);
    }

    @Test
    void whenTrinoFailsWithNothingCachedTheAnswerIs503() {
        when(this.gold.snapshot("monthly_revenue_v2")).thenThrow(new QueryTimeoutException("Trino is down"));
        RevenueService service = new RevenueService(this.gold, this.support, this.cache);
        assertThatThrownBy(() -> service.monthly(null, null, null)).isInstanceOf(UnavailableException.class);
    }

    @Test
    void aDatasetNeverPublishedIs503NotPublished() {
        when(this.gold.snapshot("monthly_revenue_v2")).thenReturn(Optional.empty());
        RevenueService service = new RevenueService(this.gold, this.support, this.cache);
        assertThatThrownBy(() -> service.monthly(null, null, null)).isInstanceOfSatisfying(DataApiException.class, e -> {
            assertThat(e.getStatus()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
            assertThat(e.getCode()).isEqualTo("NOT_PUBLISHED");
        });
    }

    @Test
    void aRepeatedQuestionIsAnsweredFromTheCache() {
        published("monthly_revenue_v2", PUBLISHED);
        RevenueService service = new RevenueService(this.gold, this.support, this.cache);
        service.monthly(null, null, null);
        service.monthly(null, null, null);
        verify(this.gold, times(1)).revenue(null, null, null);
        this.cache.evict("monthly_revenue_v2");
        service.monthly(null, null, null);
        verify(this.gold, times(2)).revenue(null, null, null);
    }

    // ---- claims ----

    static ClaimOutcome outcome(String type, boolean approved, Double days) {
        return new ClaimOutcome(type, new BigDecimal("100.00"), approved ? new BigDecimal("80.00") : BigDecimal.ZERO,
                days != null, approved, days, days == null);
    }

    @Test
    void claimsTotalsAreRecomputedFromTheClaimsPerType() {
        published("claims_analytics", PUBLISHED);
        when(this.gold.claims(null, null)).thenReturn(List.of(new ClaimsRow(LocalDate.parse("2026-11-01"), "AUTO",
                "THEFT", 3, new BigDecimal("300"), new BigDecimal("160"), new BigDecimal("0.6667"),
                new BigDecimal("2.00"), new BigDecimal("2.00"), new BigDecimal("2.80"), 0)));
        when(this.gold.claimOutcomes(null, null)).thenReturn(List.of(outcome("AUTO", true, 1.0),
                outcome("AUTO", true, 2.0), outcome("HOME", false, 3.0), outcome("HOME", false, null)));
        ClaimsView answer = new ClaimsService(this.gold, this.support, this.cache).analytics(null, null);
        assertThat(answer.items().getFirst().totalClaimed()).isEqualTo(new Money("300.00", "USD"));
        ClaimsView.Totals totals = answer.totals();
        assertThat(totals.claimCount()).isEqualTo(4);
        assertThat(totals.approvalRate()).isEqualByComparingTo("0.6667");
        assertThat(totals.p50ProcessingDays()).isEqualByComparingTo("2.00");
        assertThat(totals.openClaims()).isEqualTo(1);
        assertThat(totals.byType()).extracting(ClaimsView.ByType::policyType).containsExactly("AUTO", "HOME");
        assertThat(totals.byType().get(1).approvalRate()).isEqualByComparingTo("0");
        assertThat(answer.exclusions()).extracting(Exclusion::count).containsExactly(2L);
    }

    @Test
    void claimsFilterIsAMonthStart() {
        ClaimsService service = new ClaimsService(this.gold, this.support, this.cache);
        assertThatThrownBy(() -> service.analytics("2026-11-15", null))
                .isInstanceOfSatisfying(BadFilterException.class, e -> assertThat(e.getField()).isEqualTo("month"));
    }

    // ---- delinquency ----

    @Test
    void delinquencyAnswersTheLatestDayAtOrBeforeTheOneAsked() {
        LocalDate day = LocalDate.parse("2026-12-15");
        published("payment_delinquency", PUBLISHED);
        when(this.gold.delinquencyDay(LocalDate.parse("2026-12-16"))).thenReturn(Optional.of(day));
        SortOrder sort = SortOrder.parse("amount:asc", GoldRepository.DELINQUENCY_SORT.keySet(), "daysOverdue:desc");
        when(this.gold.delinquency(eq(day), eq("90+"), isNull(), eq(sort), eq(new Paging(2, 10)))).thenReturn(List.of(
                new DelinquencyRow(day, 1, 2, 3, new BigDecimal("12.5"), 95, "90+", "LIFE")));
        when(this.gold.delinquencyCount(day, "90+", null)).thenReturn(11L);
        when(this.gold.delinquencyBuckets(day)).thenReturn(List.of(new BucketTotal("1-30", 4, new BigDecimal("40")),
                new BucketTotal("90+", 11, new BigDecimal("100.25"))));
        DelinquencyView answer = new DelinquencyService(this.gold, this.support, this.cache)
                .list("2026-12-16", "90+", null, "amount:asc", 2, 10);
        assertThat(answer.asOfDate()).isEqualTo(day);
        assertThat(answer.freshness().asOf()).isEqualTo(day);
        assertThat(answer.appliedSort()).isEqualTo("amount:asc");
        assertThat(answer.page().totalPages()).isEqualTo(2);
        assertThat(answer.items().getFirst().amount()).isEqualTo(new Money("12.50", "USD"));
        assertThat(answer.items().getFirst().policyType()).isEqualTo("LIFE");
        assertThat(answer.totals().paymentCount()).isEqualTo(15);
        assertThat(answer.totals().amount()).isEqualTo(new Money("140.25", "USD"));
        assertThat(answer.totals().buckets()).extracting(DelinquencyView.BucketTotal::bucket)
                .containsExactly("1-30", "31-60", "61-90", "90+");
        assertThat(answer.totals().buckets().get(1).paymentCount()).isZero();
    }

    @Test
    void delinquencyWithNoSnapshotIs404NamingAsOf() {
        when(this.gold.delinquencyDay(any())).thenReturn(Optional.empty());
        DelinquencyService service = new DelinquencyService(this.gold, this.support, this.cache);
        assertThatThrownBy(() -> service.list("2020-01-01", null, null, null, null, null))
                .isInstanceOfSatisfying(DataApiException.class, e -> {
                    assertThat(e.getStatus()).isEqualTo(HttpStatus.NOT_FOUND);
                    assertThat(e.getCode()).isEqualTo("NO_SNAPSHOT");
                    assertThat(e.getField()).isEqualTo("asOf");
                });
    }

    // ---- customer 360 ----

    static Customer360Row customer(long id) {
        return new Customer360Row(id, "Ada Lovelace", "a***@example.com", "GB", "Europe", 2, new BigDecimal("1200"),
                new BigDecimal("900"), BigDecimal.ZERO, BigDecimal.ZERO, 1, new BigDecimal("50"), PUBLISHED, true);
    }

    @Test
    void anAnalystSeesTheMaskedEmailOnly() {
        published("customer_360", PUBLISHED);
        when(this.gold.customer360(7)).thenReturn(Optional.of(customer(7)));
        CustomerView answer = new CustomerService(this.gold, this.pii, this.support, this.cache)
                .customer360(7, ApiKeyRole.ANALYST);
        assertThat(answer.emailMasked()).isEqualTo("a***@example.com");
        assertThat(answer.email()).isNull();
        assertThat(answer.totalAnnualPremium()).isEqualTo(new Money("1200.00", "USD"));
        assertThat(answer.isActiveCustomer()).isTrue();
        verify(this.pii, never()).email(anyLong());
    }

    @Test
    void aSupportAgentAlsoSeesTheEmailReadEveryTime() {
        published("customer_360", PUBLISHED);
        when(this.gold.customer360(7)).thenReturn(Optional.of(customer(7)));
        when(this.pii.email(7)).thenReturn(Optional.of("ada@example.com"));
        CustomerService service = new CustomerService(this.gold, this.pii, this.support, this.cache);
        assertThat(service.customer360(7, ApiKeyRole.SUPPORT_AGENT).email()).isEqualTo("ada@example.com");
        service.customer360(7, ApiKeyRole.SUPPORT_AGENT);
        verify(this.gold, times(1)).customer360(7);
        verify(this.pii, times(2)).email(7);
    }

    @Test
    void anUnknownCustomerIs404AndThePiiPathFailingIs503() {
        published("customer_360", PUBLISHED);
        when(this.gold.customer360(8)).thenReturn(Optional.empty());
        when(this.gold.customer360(7)).thenReturn(Optional.of(customer(7)));
        when(this.pii.email(7)).thenThrow(new QueryTimeoutException("Trino is down"));
        CustomerService service = new CustomerService(this.gold, this.pii, this.support, this.cache);
        assertThatThrownBy(() -> service.customer360(8, ApiKeyRole.ANALYST))
                .isInstanceOfSatisfying(DataApiException.class,
                        e -> assertThat(e.getCode()).isEqualTo("CUSTOMER_NOT_FOUND"));
        assertThatThrownBy(() -> service.customer360(7, ApiKeyRole.SUPPORT_AGENT))
                .isInstanceOf(UnavailableException.class);
    }
}
