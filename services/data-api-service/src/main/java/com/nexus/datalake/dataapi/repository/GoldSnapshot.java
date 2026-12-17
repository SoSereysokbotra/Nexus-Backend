package com.nexus.datalake.dataapi.repository;

import java.time.Instant;
import java.time.LocalDate;

import org.jspecify.annotations.Nullable;

/**
 * A Gold table's current Iceberg snapshot ({@code main}): its id, commit time, the as-of date
 * {@code build.py} records in the summary ({@code edl.as-of-date}) and the row count.
 */
public record GoldSnapshot(String dataset, String snapshotId, Instant committedAt, @Nullable LocalDate asOf,
        @Nullable Long rowCount) {
}
