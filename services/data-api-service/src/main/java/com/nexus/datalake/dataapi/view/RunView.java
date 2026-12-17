package com.nexus.datalake.dataapi.view;

import java.time.Instant;
import java.util.List;

import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.domain.PageMeta;

import org.jspecify.annotations.Nullable;

/** Contract {@code RunSummary}, {@code RunDetail} and {@code RunPage}. */
public final class RunView {

    private RunView() {
    }

    public record Summary(String runId, String kind, String status, String sourceSystem, String entity,
            Instant startedAt, @Nullable Instant finishedAt, int attempt, @Nullable Long rowCount,
            @Nullable String errorCode) {
    }

    public record Detail(String runId, String kind, String status, String sourceSystem, String entity,
            Instant startedAt, @Nullable Instant finishedAt, int attempt, @Nullable Long rowCount,
            @Nullable String errorCode, Freshness freshness, @Nullable Instant windowStart, @Nullable Instant windowEnd,
            @Nullable Integer contractVersion, @Nullable Long bytes, @Nullable Integer files,
            @Nullable Long rowsUpserted, @Nullable Long rowsQuarantined, @Nullable Long rowsDropped,
            @Nullable Boolean fullRebuild, @Nullable String cursor, @Nullable String pipelineRunId,
            @Nullable String error, List<QualityView.Rule> dq, @Nullable List<String> sourceBatches) {
    }

    public record Page(Freshness freshness, List<Summary> items, PageMeta page, String appliedSort) {
    }
}
