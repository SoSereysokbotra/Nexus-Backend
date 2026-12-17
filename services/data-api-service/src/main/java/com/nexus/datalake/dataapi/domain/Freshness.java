package com.nexus.datalake.dataapi.domain;

import java.time.Instant;
import java.time.LocalDate;

import org.jspecify.annotations.Nullable;

/**
 * How current an answer is (spec §7.6, contract {@code Freshness}): the day it answers for,
 * the snapshot it was read from and when that snapshot was published.
 *
 * @param asOf        the UTC day the data answers for
 * @param publishedAt when the snapshot was committed; null if never published
 * @param snapshotId  the Iceberg snapshot id, as a string (it does not fit a JSON number)
 * @param stale       true when the answer is older than the service's freshness claim
 * @param staleReason a short, safe sentence saying why
 * @param sampleData  always false here; only the frontend's stand-in server sets it
 */
public record Freshness(LocalDate asOf, @Nullable Instant publishedAt, @Nullable String snapshotId, boolean stale,
        @Nullable String staleReason, boolean sampleData) {

    public static Freshness of(LocalDate asOf, @Nullable Instant publishedAt, @Nullable String snapshotId) {
        return new Freshness(asOf, publishedAt, snapshotId, false, null, false);
    }

    /** The same answer marked stale. The first reason given is kept. */
    public Freshness markStale(String reason) {
        return this.stale ? this : new Freshness(this.asOf, this.publishedAt, this.snapshotId, true, reason, false);
    }
}
