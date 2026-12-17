package com.nexus.datalake.dataapi.view;

import java.time.LocalDate;
import java.util.List;

import com.nexus.datalake.dataapi.domain.Exclusion;
import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.domain.Money;

/** Contract {@code RevenueResponse} (Q2). */
public record RevenueView(Freshness freshness, List<Month> items, Totals totals, List<Exclusion> exclusions) {

    public record Month(LocalDate revenueMonth, String policyType, long completedPaymentCount, Money grossRevenue,
            Money refunds, Money netRevenue) {
    }

    public record Totals(LocalDate from, LocalDate to, int monthCount, long completedPaymentCount, Money grossRevenue,
            Money refunds, Money netRevenue) {
    }
}
