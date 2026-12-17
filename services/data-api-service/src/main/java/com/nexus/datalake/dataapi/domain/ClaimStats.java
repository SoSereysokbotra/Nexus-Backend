package com.nexus.datalake.dataapi.domain;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Arrays;
import java.util.List;

import org.jspecify.annotations.Nullable;

/**
 * Claims figures over any set of claims, computed as {@code gold.claims_analytics} computes them
 * for one of its rows (§7.4.1), so a total over several rows is right where adding them up would
 * not be: a rate is approved ÷ decided, and a percentile is taken over the claims themselves.
 *
 * <ul>
 * <li>{@code approvalRate}: approved ÷ decided, 4 places; null when nothing is decided</li>
 * <li>{@code avg}, {@code p50}, {@code p90} processing days: over closed claims, 2 places;
 * null when none is closed. Percentiles interpolate linearly between the two nearest claims,
 * as Spark's {@code percentile} does.</li>
 * </ul>
 * Rounding is half-up, as Spark's cast to {@code decimal} rounds.
 */
public record ClaimStats(long claimCount, BigDecimal totalClaimed, BigDecimal totalApproved,
        @Nullable BigDecimal approvalRate, @Nullable BigDecimal avgProcessingDays,
        @Nullable BigDecimal p50ProcessingDays, @Nullable BigDecimal p90ProcessingDays, long openClaims) {

    /** One claim, as {@code gold.claim_outcomes} stores it. */
    public record Claim(BigDecimal claimAmount, BigDecimal approvedAmount, boolean decided, boolean approved,
            @Nullable Double processingDays, boolean open) {
    }

    public static ClaimStats of(List<Claim> claims) {
        BigDecimal claimed = BigDecimal.ZERO;
        BigDecimal approvedAmount = BigDecimal.ZERO;
        long decided = 0;
        long approved = 0;
        long open = 0;
        double[] days = new double[claims.size()];
        int closed = 0;
        for (Claim claim : claims) {
            claimed = claimed.add(claim.claimAmount());
            approvedAmount = approvedAmount.add(claim.approvedAmount());
            decided += claim.decided() ? 1 : 0;
            approved += claim.approved() ? 1 : 0;
            open += claim.open() ? 1 : 0;
            if (claim.processingDays() != null) {
                days[closed++] = claim.processingDays();
            }
        }
        double[] sorted = Arrays.copyOf(days, closed);
        Arrays.sort(sorted);
        BigDecimal rate = decided == 0 ? null
                : BigDecimal.valueOf(approved).divide(BigDecimal.valueOf(decided), 4, RoundingMode.HALF_UP);
        return new ClaimStats(claims.size(), claimed, approvedAmount, rate, days(mean(sorted)),
                days(percentile(sorted, 0.5)), days(percentile(sorted, 0.9)), open);
    }

    /** Linear interpolation between the closest ranks; null for no values. */
    static @Nullable Double percentile(double[] sorted, double p) {
        if (sorted.length == 0) {
            return null;
        }
        double position = p * (sorted.length - 1);
        int lower = (int) Math.floor(position);
        int upper = (int) Math.ceil(position);
        return sorted[lower] + (position - lower) * (sorted[upper] - sorted[lower]);
    }

    static @Nullable Double mean(double[] values) {
        if (values.length == 0) {
            return null;
        }
        double sum = 0;
        for (double value : values) {
            sum += value;
        }
        return sum / values.length;
    }

    private static @Nullable BigDecimal days(@Nullable Double value) {
        return value == null ? null : BigDecimal.valueOf(value).setScale(2, RoundingMode.HALF_UP);
    }
}
