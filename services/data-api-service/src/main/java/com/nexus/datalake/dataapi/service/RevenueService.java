package com.nexus.datalake.dataapi.service;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;

import com.nexus.datalake.dataapi.cache.GoldCache;
import com.nexus.datalake.dataapi.domain.Exclusion;
import com.nexus.datalake.dataapi.domain.Filters;
import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.domain.Money;
import com.nexus.datalake.dataapi.repository.GoldRepository;
import com.nexus.datalake.dataapi.repository.GoldRepository.RevenueRow;
import com.nexus.datalake.dataapi.view.RevenueView;

import org.jspecify.annotations.Nullable;

import org.springframework.stereotype.Service;

/** Q2: money received per month and policy type, from {@code gold.monthly_revenue_v2}. */
@Service
public class RevenueService {

    public static final String ENDPOINT = "/v1/revenue/monthly";

    public static final String DATASET = "monthly_revenue_v2";

    record Loaded(List<RevenueRow> rows, Freshness freshness, List<Exclusion> exclusions) {
    }

    private final GoldRepository gold;

    private final GoldSupport support;

    private final GoldCache cache;

    public RevenueService(GoldRepository gold, GoldSupport support, GoldCache cache) {
        this.gold = gold;
        this.support = support;
        this.cache = cache;
    }

    public RevenueView monthly(@Nullable String fromParam, @Nullable String toParam, @Nullable String policyTypeParam) {
        LocalDate from = Filters.month(fromParam, "from");
        LocalDate to = Filters.month(toParam, "to");
        Filters.ordered(from, to, "to");
        String policyType = Filters.oneOf(policyTypeParam, Filters.POLICY_TYPES, "policyType");
        GoldCache.Served<Loaded> served = this.cache.get(ENDPOINT, List.of(DATASET),
                "revenue|" + from + "|" + to + "|" + policyType,
                () -> new Loaded(this.gold.revenue(from, to, policyType),
                        GoldSupport.freshness(this.support.snapshot(DATASET)), this.support.exclusions(DATASET)));
        Loaded loaded = served.value();
        Freshness freshness = this.support.assess(loaded.freshness(), served.fromFallback());
        List<RevenueView.Month> items = loaded.rows().stream()
                .map(row -> new RevenueView.Month(row.revenueMonth(), row.policyType(), row.completedPaymentCount(),
                        Money.of(row.grossRevenue()), Money.of(row.refunds()), Money.of(row.netRevenue())))
                .toList();
        return new RevenueView(freshness, items, totals(loaded.rows(), from, to, freshness.asOf()), loaded.exclusions());
    }

    /** Over exactly the rows returned (A3); the range is the one asked for, else the rows' own. */
    static RevenueView.Totals totals(List<RevenueRow> rows, @Nullable LocalDate from, @Nullable LocalDate to,
            LocalDate asOf) {
        LocalDate first = rows.stream().map(RevenueRow::revenueMonth).min(LocalDate::compareTo).orElse(null);
        LocalDate last = rows.stream().map(RevenueRow::revenueMonth).max(LocalDate::compareTo).orElse(null);
        LocalDate fallback = asOf.withDayOfMonth(1);
        long months = rows.stream().map(RevenueRow::revenueMonth).distinct().count();
        return new RevenueView.Totals(
                Objects.requireNonNullElse(from, Objects.requireNonNullElse(first, fallback)),
                Objects.requireNonNullElse(to, Objects.requireNonNullElse(last, fallback)),
                (int) months,
                rows.stream().mapToLong(RevenueRow::completedPaymentCount).sum(),
                Money.of(sum(rows.stream().map(RevenueRow::grossRevenue).toList())),
                Money.of(sum(rows.stream().map(RevenueRow::refunds).toList())),
                Money.of(sum(rows.stream().map(RevenueRow::netRevenue).toList())));
    }

    private static BigDecimal sum(List<BigDecimal> values) {
        return values.stream().filter(Objects::nonNull).reduce(BigDecimal.ZERO, BigDecimal::add);
    }
}
