package com.nexus.datalake.dataapi.domain;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.jspecify.annotations.Nullable;

/** Records a Gold build left out, and why (contract {@code Exclusions}, A4). */
public record Exclusion(String label, long count, @Nullable String reason) {

    /** The reasons, in the words of the Gold data dictionary (docs/data-dictionary/gold.md). */
    static final Map<String, String> REASONS = Map.of(
            "excluded_payments", "Payments whose policy is not in Silver, so their policy type is unknown.",
            "orphan_payments", "Payments whose customer is not in Customer 360.",
            "orphan_claims", "Claims whose policy or customer is not in Silver.",
            "orphan_paid_claims", "Paid claims whose policy is not in Silver.");

    /** One exclusion per label of a Gold publish's {@code excluded} counts, in label order. */
    public static List<Exclusion> from(Map<String, Long> excluded) {
        List<Exclusion> exclusions = new ArrayList<>();
        excluded.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> exclusions.add(new Exclusion(entry.getKey(), entry.getValue(), REASONS.get(entry.getKey()))));
        return exclusions;
    }
}
