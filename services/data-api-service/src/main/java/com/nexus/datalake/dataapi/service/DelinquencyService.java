package com.nexus.datalake.dataapi.service;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.nexus.datalake.dataapi.cache.GoldCache;
import com.nexus.datalake.dataapi.domain.Filters;
import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.domain.Money;
import com.nexus.datalake.dataapi.domain.PageMeta;
import com.nexus.datalake.dataapi.domain.Paging;
import com.nexus.datalake.dataapi.domain.SortOrder;
import com.nexus.datalake.dataapi.error.DataApiException;
import com.nexus.datalake.dataapi.repository.GoldRepository;
import com.nexus.datalake.dataapi.repository.GoldRepository.BucketTotal;
import com.nexus.datalake.dataapi.repository.GoldRepository.DelinquencyRow;
import com.nexus.datalake.dataapi.view.DelinquencyView;

import org.jspecify.annotations.Nullable;

import org.springframework.stereotype.Service;

/**
 * Q5: one snapshot day of {@code gold.payment_delinquency}, paged, with the whole day's totals.
 * The day is the latest published one at or before the day asked for.
 */
@Service
public class DelinquencyService {

    public static final String ENDPOINT = "/v1/delinquency";

    public static final String DATASET = "payment_delinquency";

    public static final String DEFAULT_SORT = "daysOverdue:desc";

    record Loaded(LocalDate day, List<DelinquencyRow> rows, long total, List<BucketTotal> buckets,
            Freshness freshness) {
    }

    private final GoldRepository gold;

    private final GoldSupport support;

    private final GoldCache cache;

    public DelinquencyService(GoldRepository gold, GoldSupport support, GoldCache cache) {
        this.gold = gold;
        this.support = support;
        this.cache = cache;
    }

    public DelinquencyView list(@Nullable String asOfParam, @Nullable String bucketParam,
            @Nullable String policyTypeParam, @Nullable String sortParam, @Nullable Integer page,
            @Nullable Integer pageSize) {
        LocalDate asked = Filters.date(asOfParam, "asOf");
        String bucket = Filters.oneOf(bucketParam, Filters.AGING_BUCKETS, "bucket");
        String policyType = Filters.oneOf(policyTypeParam, Filters.POLICY_TYPES, "policyType");
        SortOrder sort = SortOrder.parse(sortParam, GoldRepository.DELINQUENCY_SORT.keySet(), DEFAULT_SORT);
        Paging paging = Paging.of(page, pageSize);
        String key = String.join("|", "delinquency", String.valueOf(asked), String.valueOf(bucket),
                String.valueOf(policyType), sort.applied(), String.valueOf(paging.page()),
                String.valueOf(paging.pageSize()));
        GoldCache.Served<Loaded> served = this.cache.get(ENDPOINT, List.of(DATASET), key, () -> {
            LocalDate day = this.gold.delinquencyDay(asked).orElseThrow(() -> DataApiException.notFound("NO_SNAPSHOT",
                    asked == null ? "No overdue-payment snapshot has been published yet."
                            : "No overdue-payment snapshot was published on or before " + asked + ".",
                    "asOf"));
            Freshness snapshot = GoldSupport.freshness(this.support.snapshot(DATASET));
            return new Loaded(day, this.gold.delinquency(day, bucket, policyType, sort, paging),
                    this.gold.delinquencyCount(day, bucket, policyType), this.gold.delinquencyBuckets(day),
                    new Freshness(day, snapshot.publishedAt(), snapshot.snapshotId(), false, null, false));
        });
        Loaded loaded = served.value();
        Freshness freshness = this.support.assess(loaded.freshness(), served.fromFallback());
        List<DelinquencyView.Row> items = loaded.rows().stream()
                .map(row -> new DelinquencyView.Row(row.asOfDate(), row.customerId(), row.policyId(), row.paymentId(),
                        Money.of(row.amount()), row.daysOverdue(), row.agingBucket(), row.policyType()))
                .toList();
        return new DelinquencyView(freshness, loaded.day(), items, PageMeta.of(paging, loaded.total()),
                totals(loaded.day(), loaded.buckets()), sort.applied());
    }

    /** Every bucket, in order, with zeros for an empty one. */
    static DelinquencyView.Totals totals(LocalDate day, List<BucketTotal> buckets) {
        Map<String, BucketTotal> byBucket = buckets.stream()
                .collect(Collectors.toMap(BucketTotal::bucket, Function.identity()));
        List<DelinquencyView.BucketTotal> all = Filters.AGING_BUCKETS.stream().map(name -> {
            BucketTotal total = byBucket.get(name);
            return total == null ? new DelinquencyView.BucketTotal(name, 0, Money.of(BigDecimal.ZERO))
                    : new DelinquencyView.BucketTotal(name, total.paymentCount(), Money.of(total.amount()));
        }).toList();
        long count = buckets.stream().mapToLong(BucketTotal::paymentCount).sum();
        BigDecimal amount = buckets.stream().map(BucketTotal::amount).reduce(BigDecimal.ZERO, BigDecimal::add);
        return new DelinquencyView.Totals(day, count, Money.of(amount), all);
    }
}
