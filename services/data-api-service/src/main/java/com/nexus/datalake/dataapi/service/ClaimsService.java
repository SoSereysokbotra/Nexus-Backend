package com.nexus.datalake.dataapi.service;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import com.nexus.datalake.dataapi.cache.GoldCache;
import com.nexus.datalake.dataapi.domain.ClaimStats;
import com.nexus.datalake.dataapi.domain.Exclusion;
import com.nexus.datalake.dataapi.domain.Filters;
import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.domain.Money;
import com.nexus.datalake.dataapi.repository.GoldRepository;
import com.nexus.datalake.dataapi.repository.GoldRepository.ClaimOutcome;
import com.nexus.datalake.dataapi.repository.GoldRepository.ClaimsRow;
import com.nexus.datalake.dataapi.view.ClaimsView;

import org.jspecify.annotations.Nullable;

import org.springframework.stereotype.Service;

/**
 * Q3 and Q4: the rows of {@code gold.claims_analytics}, and totals recomputed from the claims
 * behind them ({@code gold.claim_outcomes}), so rates and percentiles are right (A3).
 */
@Service
public class ClaimsService {

    public static final String ENDPOINT = "/v1/claims/analytics";

    public static final String DATASET = "claims_analytics";

    public static final String OUTCOMES = "claim_outcomes";

    record Loaded(List<ClaimsRow> rows, List<ClaimOutcome> claims, Freshness freshness, List<Exclusion> exclusions) {
    }

    private final GoldRepository gold;

    private final GoldSupport support;

    private final GoldCache cache;

    public ClaimsService(GoldRepository gold, GoldSupport support, GoldCache cache) {
        this.gold = gold;
        this.support = support;
        this.cache = cache;
    }

    public ClaimsView analytics(@Nullable String monthParam, @Nullable String policyTypeParam) {
        LocalDate month = Filters.month(monthParam, "month");
        String policyType = Filters.oneOf(policyTypeParam, Filters.POLICY_TYPES, "policyType");
        GoldCache.Served<Loaded> served = this.cache.get(ENDPOINT, List.of(DATASET, OUTCOMES),
                "claims|" + month + "|" + policyType,
                () -> new Loaded(this.gold.claims(month, policyType), this.gold.claimOutcomes(month, policyType),
                        GoldSupport.freshness(this.support.snapshot(DATASET)), this.support.exclusions(DATASET)));
        Loaded loaded = served.value();
        Freshness freshness = this.support.assess(loaded.freshness(), served.fromFallback());
        List<ClaimsView.Row> items = loaded.rows().stream()
                .map(row -> new ClaimsView.Row(row.filedMonth(), row.policyType(), row.claimType(), row.claimCount(),
                        Money.of(row.totalClaimed()), Money.of(row.totalApproved()), row.approvalRate(),
                        row.avgProcessingDays(), row.p50ProcessingDays(), row.p90ProcessingDays(), row.openClaims()))
                .toList();
        return new ClaimsView(freshness, items, totals(loaded.claims()), loaded.exclusions());
    }

    static ClaimsView.Totals totals(List<ClaimOutcome> claims) {
        ClaimStats all = ClaimStats.of(claims.stream().map(ClaimsService::claim).toList());
        Map<String, List<ClaimOutcome>> byType = claims.stream()
                .collect(Collectors.groupingBy(ClaimOutcome::policyType, TreeMap::new, Collectors.toList()));
        List<ClaimsView.ByType> types = byType.entrySet().stream().map(entry -> {
            ClaimStats stats = ClaimStats.of(entry.getValue().stream().map(ClaimsService::claim).toList());
            return new ClaimsView.ByType(entry.getKey(), stats.claimCount(), Money.of(stats.totalClaimed()),
                    Money.of(stats.totalApproved()), stats.approvalRate(), stats.avgProcessingDays(),
                    stats.p50ProcessingDays(), stats.p90ProcessingDays(), stats.openClaims());
        }).toList();
        return new ClaimsView.Totals(all.claimCount(), Money.of(all.totalClaimed()), Money.of(all.totalApproved()),
                all.approvalRate(), all.avgProcessingDays(), all.p50ProcessingDays(), all.p90ProcessingDays(),
                all.openClaims(), types);
    }

    private static ClaimStats.Claim claim(ClaimOutcome outcome) {
        return new ClaimStats.Claim(outcome.claimAmount(), outcome.approvedAmount(), outcome.decided(),
                outcome.approved(), outcome.processingDays(), outcome.open());
    }
}
