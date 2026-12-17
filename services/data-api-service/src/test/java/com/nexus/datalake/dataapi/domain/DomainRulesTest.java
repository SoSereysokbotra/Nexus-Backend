package com.nexus.datalake.dataapi.domain;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.nexus.datalake.dataapi.error.BadFilterException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DomainRulesTest {

    // ---- Money ----

    @Test
    void moneyHasTwoPlacesRoundedHalfUpAndNullStaysNull() {
        assertThat(Money.of(new BigDecimal("1234.5"))).isEqualTo(new Money("1234.50", "USD"));
        assertThat(Money.of(new BigDecimal("0.005")).amount()).isEqualTo("0.01");
        assertThat(Money.of(new BigDecimal("1E+3")).amount()).isEqualTo("1000.00");
        assertThat(Money.of(null)).isEqualTo(new Money(null, "USD"));
    }

    // ---- Freshness ----

    private static final Instant NOW = Instant.parse("2026-12-17T10:00:00Z");

    private final FreshnessPolicy policy = new FreshnessPolicy(Duration.ofHours(48));

    @Test
    void aRecentSnapshotIsFresh() {
        Freshness recent = Freshness.of(LocalDate.parse("2026-12-17"), NOW.minus(Duration.ofHours(8)), "42");
        assertThat(this.policy.assess(recent, NOW, false)).isEqualTo(recent);
        assertThat(this.policy.isFresh(recent.publishedAt(), NOW)).isTrue();
    }

    @Test
    void aSnapshotOlderThanTheLimitIsStale() {
        Freshness old = Freshness.of(LocalDate.parse("2026-12-14"), NOW.minus(Duration.ofHours(49)), "41");
        Freshness assessed = this.policy.assess(old, NOW, false);
        assertThat(assessed.stale()).isTrue();
        assertThat(assessed.staleReason()).isEqualTo("The last Gold publish is older than 48 hours.");
        assertThat(this.policy.isFresh(old.publishedAt(), NOW)).isFalse();
    }

    @Test
    void theFallbackIsStaleAndItsReasonWins() {
        Freshness old = Freshness.of(LocalDate.parse("2026-12-14"), NOW.minus(Duration.ofDays(5)), "41");
        Freshness assessed = this.policy.assess(old, NOW, true);
        assertThat(assessed.stale()).isTrue();
        assertThat(assessed.staleReason()).isEqualTo(FreshnessPolicy.FALLBACK_REASON);
        assertThat(assessed.sampleData()).isFalse();
    }

    @Test
    void neverPublishedIsNotStale() {
        Freshness never = Freshness.of(LocalDate.parse("2026-12-17"), null, null);
        assertThat(this.policy.assess(never, NOW, false).stale()).isFalse();
    }

    // ---- Paging and sorting ----

    @Test
    void pagingDefaultsAndOffsets() {
        assertThat(Paging.of(null, null)).isEqualTo(new Paging(1, 50));
        assertThat(Paging.of(3, 20).offset()).isEqualTo(40);
        assertThat(PageMeta.of(new Paging(2, 20), 41)).isEqualTo(new PageMeta(2, 20, 41, 3));
        assertThat(PageMeta.of(new Paging(1, 20), 0).totalPages()).isZero();
    }

    @ParameterizedTest
    @CsvSource({ "0,10,page", "1,0,pageSize", "1,201,pageSize" })
    void pagingOutOfRangeNamesTheParameter(int page, int size, String field) {
        assertThatThrownBy(() -> Paging.of(page, size)).isInstanceOfSatisfying(BadFilterException.class,
                exception -> assertThat(exception.getField()).isEqualTo(field));
    }

    @Test
    void sortParsesAndEchoes() {
        SortOrder sort = SortOrder.parse("amount:asc", Set.of("amount", "daysOverdue"), "daysOverdue:desc");
        assertThat(sort.applied()).isEqualTo("amount:asc");
        assertThat(sort.direction()).isEqualTo("ASC");
        assertThat(SortOrder.parse(null, Set.of("startedAt"), "startedAt:desc").direction()).isEqualTo("DESC");
    }

    @ParameterizedTest
    @CsvSource({ "amount", "amount:up", "price:asc", "amount:asc:x" })
    void aWrongSortIsABadFilter(String raw) {
        assertThatThrownBy(() -> SortOrder.parse(raw, Set.of("amount"), "amount:desc"))
                .isInstanceOfSatisfying(BadFilterException.class,
                        exception -> assertThat(exception.getField()).isEqualTo("sort"));
    }

    // ---- Filters ----

    @Test
    void filtersAcceptTheContractSpellingOnly() {
        assertThat(Filters.oneOf("AUTO", Filters.POLICY_TYPES, "policyType")).isEqualTo("AUTO");
        assertThat(Filters.oneOf(" ", Filters.POLICY_TYPES, "policyType")).isNull();
        assertThatThrownBy(() -> Filters.oneOf("auto", Filters.POLICY_TYPES, "policyType"))
                .isInstanceOf(BadFilterException.class);
        assertThat(Filters.oneOf("90+", Filters.AGING_BUCKETS, "bucket")).isEqualTo("90+");
    }

    @Test
    void datesAndMonthsAreChecked() {
        assertThat(Filters.date("2026-12-16", "asOf")).isEqualTo(LocalDate.parse("2026-12-16"));
        assertThat(Filters.date(null, "asOf")).isNull();
        assertThatThrownBy(() -> Filters.date("16/12/2026", "asOf")).isInstanceOfSatisfying(BadFilterException.class,
                exception -> assertThat(exception.getField()).isEqualTo("asOf"));
        assertThat(Filters.month("2026-12-01", "from")).isEqualTo(LocalDate.parse("2026-12-01"));
        assertThatThrownBy(() -> Filters.month("2026-12-02", "from")).isInstanceOf(BadFilterException.class);
    }

    @Test
    void instantsNeedAZoneAndRangesAnOrder() {
        assertThat(Filters.instant("2026-12-16T00:00:00Z", "from")).isEqualTo(Instant.parse("2026-12-16T00:00:00Z"));
        assertThat(Filters.instant("", "from")).isNull();
        assertThatThrownBy(() -> Filters.instant("2026-12-16T00:00:00", "from")).isInstanceOf(BadFilterException.class);
        Filters.ordered(LocalDate.parse("2026-01-01"), null, "to");
        assertThatThrownBy(() -> Filters.ordered(LocalDate.parse("2026-02-01"), LocalDate.parse("2026-01-01"), "to"))
                .isInstanceOfSatisfying(BadFilterException.class,
                        exception -> assertThat(exception.getField()).isEqualTo("to"));
    }

    // ---- Error codes ----

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
            "ConnectionError: could not reach crm_db|CONNECTION_ERROR",
            "psycopg.errors.UndefinedTable: relation missing|UNDEFINED_TABLE",
            "HTTPError: 502|HTTP_ERROR",
            "BLOCKED: payment.payments quarantined 7%|BLOCKED",
            "TimeoutError|TIMEOUT_ERROR",
            "the job was killed by the OOM killer|RUN_FAILED" })
    void errorCodesComeFromTheExceptionName(String error, String code) {
        assertThat(ErrorCodes.of(error)).isEqualTo(code);
    }

    @Test
    void noErrorHasNoCode() {
        assertThat(ErrorCodes.of(null)).isNull();
        assertThat(ErrorCodes.of("  ")).isNull();
    }

    // ---- Exclusions ----

    @Test
    void exclusionsAreSortedAndExplained() {
        Map<String, Long> excluded = new LinkedHashMap<>();
        excluded.put("orphan_payments", 3L);
        excluded.put("custom_rule", 1L);
        assertThat(Exclusion.from(excluded)).containsExactly(new Exclusion("custom_rule", 1, null),
                new Exclusion("orphan_payments", 3, "Payments whose customer is not in Customer 360."));
        assertThat(Exclusion.from(Map.of())).isEmpty();
    }

    // ---- Claim statistics ----

    private static ClaimStats.Claim closed(String amount, String approved, boolean isApproved, double days) {
        return new ClaimStats.Claim(new BigDecimal(amount), new BigDecimal(approved), true, isApproved, days, false);
    }

    @Test
    void claimStatsInterpolatePercentilesAsSparkDoes() {
        List<ClaimStats.Claim> claims = List.of(closed("100.00", "100.00", true, 1.0),
                closed("200.00", "0.00", false, 2.0), closed("300.00", "150.00", true, 3.0),
                closed("400.00", "400.00", true, 4.0),
                new ClaimStats.Claim(new BigDecimal("50.00"), BigDecimal.ZERO, false, false, null, true));
        ClaimStats stats = ClaimStats.of(claims);
        assertThat(stats.claimCount()).isEqualTo(5);
        assertThat(stats.totalClaimed()).isEqualByComparingTo("1050.00");
        assertThat(stats.totalApproved()).isEqualByComparingTo("650.00");
        assertThat(stats.approvalRate()).isEqualByComparingTo("0.7500");
        assertThat(stats.avgProcessingDays()).isEqualByComparingTo("2.50");
        assertThat(stats.p50ProcessingDays()).isEqualByComparingTo("2.50");
        assertThat(stats.p90ProcessingDays()).isEqualByComparingTo("3.70");
        assertThat(stats.openClaims()).isEqualTo(1);
    }

    @Test
    void claimStatsRoundHalfUpAndKeepNullsForNothingDecidedOrClosed() {
        ClaimStats none = ClaimStats.of(List.of());
        assertThat(none.approvalRate()).isNull();
        assertThat(none.p50ProcessingDays()).isNull();
        assertThat(none.avgProcessingDays()).isNull();
        ClaimStats thirds = ClaimStats.of(List.of(closed("1", "1", true, 0.125), closed("1", "1", true, 0.125),
                closed("1", "0", false, 0.125)));
        assertThat(thirds.approvalRate()).isEqualByComparingTo("0.6667");
        assertThat(thirds.p50ProcessingDays()).isEqualByComparingTo("0.13");
        assertThat(ClaimStats.percentile(new double[] { 5.0 }, 0.9)).isEqualTo(5.0);
    }
}
