package com.nexus.datalake.dataapi.view;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;

import com.nexus.datalake.dataapi.domain.Exclusion;
import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.domain.Money;

import org.jspecify.annotations.Nullable;

/** Contract {@code ClaimsResponse} (Q3, Q4). */
public record ClaimsView(Freshness freshness, List<Row> items, Totals totals, List<Exclusion> exclusions) {

    public record Row(LocalDate filedMonth, String policyType, String claimType, long claimCount, Money totalClaimed,
            Money totalApproved, @Nullable BigDecimal approvalRate, @Nullable BigDecimal avgProcessingDays,
            @Nullable BigDecimal p50ProcessingDays, @Nullable BigDecimal p90ProcessingDays, long openClaims) {
    }

    public record ByType(String policyType, long claimCount, Money totalClaimed, Money totalApproved,
            @Nullable BigDecimal approvalRate, @Nullable BigDecimal avgProcessingDays,
            @Nullable BigDecimal p50ProcessingDays, @Nullable BigDecimal p90ProcessingDays, long openClaims) {
    }

    public record Totals(long claimCount, Money totalClaimed, Money totalApproved, @Nullable BigDecimal approvalRate,
            @Nullable BigDecimal avgProcessingDays, @Nullable BigDecimal p50ProcessingDays,
            @Nullable BigDecimal p90ProcessingDays, long openClaims, List<ByType> byType) {
    }
}
