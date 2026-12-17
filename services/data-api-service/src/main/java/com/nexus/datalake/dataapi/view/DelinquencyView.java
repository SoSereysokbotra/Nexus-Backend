package com.nexus.datalake.dataapi.view;

import java.time.LocalDate;
import java.util.List;

import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.domain.Money;
import com.nexus.datalake.dataapi.domain.PageMeta;

import org.jspecify.annotations.Nullable;

/** Contract {@code DelinquencyResponse} (Q5). */
public record DelinquencyView(Freshness freshness, LocalDate asOfDate, List<Row> items, PageMeta page, Totals totals,
        String appliedSort) {

    public record Row(LocalDate asOfDate, long customerId, long policyId, long paymentId, Money amount, int daysOverdue,
            String agingBucket, @Nullable String policyType) {
    }

    public record BucketTotal(String bucket, long paymentCount, Money amount) {
    }

    public record Totals(LocalDate asOfDate, long paymentCount, Money amount, List<BucketTotal> buckets) {
    }
}
