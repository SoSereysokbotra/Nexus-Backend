package com.nexus.datalake.dataapi.view;

import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import com.nexus.datalake.dataapi.domain.Freshness;

import org.jspecify.annotations.Nullable;

/** Contract {@code PlatformSummary}, {@code GoldPublish} and {@code StreamList}. */
public final class PlatformView {

    private PlatformView() {
    }

    public record Summary(Freshness freshness, Instant generatedAt, Runs runsLast24h, GoldPublish lastGoldPublish,
            Datasets datasets, Streams streams, Quarantine openQuarantine) {
    }

    public record Runs(long total, long committed, long failed, long running, RunView.@Nullable Summary lastFailure) {
    }

    public record GoldPublish(String status, @Nullable String runId, @Nullable Instant publishedAt,
            @Nullable LocalDate asOf, int datasetCount, @Nullable String blockedReason) {
    }

    public record Datasets(int total, int fresh, int stale, int neverPublished) {
    }

    public record Streams(int total, int healthy, int degraded, int down) {
    }

    public record Quarantine(long total, Map<String, Long> byStatus) {
    }

    public record StreamList(Freshness freshness, List<Stream> items) {
    }

    public record Stream(String name, String status, @Nullable Instant lastProgressAt,
            @Nullable Long consumerLagEvents, List<Check> checks) {
    }

    public record Check(String name, String status, @Nullable String detail) {
    }
}
