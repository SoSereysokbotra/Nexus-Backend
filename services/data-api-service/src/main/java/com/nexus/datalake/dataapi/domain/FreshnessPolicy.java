package com.nexus.datalake.dataapi.domain;

import java.time.Duration;
import java.time.Instant;

/**
 * When an answer is stale (spec §7.6 "Failure"): it came from the service's last good copy
 * because Trino did not answer, or its Gold snapshot is older than the freshness claim.
 */
public final class FreshnessPolicy {

    public static final String FALLBACK_REASON =
            "The query engine is not answering, so this is the last answer the service kept.";

    private final Duration limit;

    public FreshnessPolicy(Duration limit) {
        this.limit = limit;
    }

    public Duration limit() {
        return this.limit;
    }

    public Freshness assess(Freshness freshness, Instant now, boolean fromFallback) {
        Freshness assessed = fromFallback ? freshness.markStale(FALLBACK_REASON) : freshness;
        if (assessed.publishedAt() != null && assessed.publishedAt().plus(this.limit).isBefore(now)) {
            return assessed.markStale("The last Gold publish is older than " + this.limit.toHours() + " hours.");
        }
        return assessed;
    }

    /** Whether a dataset published at {@code publishedAt} is still within the claim. */
    public boolean isFresh(Instant publishedAt, Instant now) {
        return !publishedAt.plus(this.limit).isBefore(now);
    }
}
