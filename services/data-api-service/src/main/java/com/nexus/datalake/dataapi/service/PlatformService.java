package com.nexus.datalake.dataapi.service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.nexus.datalake.dataapi.config.DataApiProperties;
import com.nexus.datalake.dataapi.domain.ErrorCodes;
import com.nexus.datalake.dataapi.domain.Filters;
import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.domain.PageMeta;
import com.nexus.datalake.dataapi.domain.Paging;
import com.nexus.datalake.dataapi.domain.SortOrder;
import com.nexus.datalake.dataapi.error.DataApiException;
import com.nexus.datalake.dataapi.error.UnavailableException;
import com.nexus.datalake.dataapi.repository.GoldRepository;
import com.nexus.datalake.dataapi.repository.MetaRepository;
import com.nexus.datalake.dataapi.repository.MetaRepository.DqRow;
import com.nexus.datalake.dataapi.repository.MetaRepository.GateRow;
import com.nexus.datalake.dataapi.repository.MetaRepository.GoldPublishRow;
import com.nexus.datalake.dataapi.repository.MetaRepository.Run;
import com.nexus.datalake.dataapi.view.DatasetView;
import com.nexus.datalake.dataapi.view.PlatformView;
import com.nexus.datalake.dataapi.view.QualityView;
import com.nexus.datalake.dataapi.view.RunView;

import org.jspecify.annotations.Nullable;

import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

/**
 * The dashboard's platform answers (contract A1): runs, data quality, streams and the summary.
 * They are read live, not cached: the run history changes all day, not once per Gold publish.
 */
@Service
public class PlatformService {

    public static final String DEFAULT_SORT = "startedAt:desc";

    public static final List<String> QUARANTINE_STATUSES = List.of("OPEN", "FIXED_AT_SOURCE", "ACCEPTED", "IGNORED");

    private final MetaRepository meta;

    private final GoldRepository gold;

    private final DatasetService datasets;

    private final StreamService streams;

    private final RuleCatalogue rules;

    private final GoldSupport support;

    private final double threshold;

    private final Clock clock;

    public PlatformService(MetaRepository meta, GoldRepository gold, DatasetService datasets, StreamService streams,
            RuleCatalogue rules, GoldSupport support, DataApiProperties properties, Clock clock) {
        this.meta = meta;
        this.gold = gold;
        this.datasets = datasets;
        this.streams = streams;
        this.rules = rules;
        this.support = support;
        this.threshold = properties.gateThreshold();
        this.clock = clock;
    }

    // ------------------------------------------------------------------ summary

    public PlatformView.Summary summary() {
        Instant now = this.clock.instant();
        Instant since = now.minus(Duration.ofHours(24));
        MetaRepository.RunCounts counts = this.meta.runCounts(since);
        RunView.Summary lastFailure = this.meta.lastFailure(since).map(PlatformService::summary).orElse(null);
        List<DatasetView.Summary> summaries = this.datasets.states().summaries();
        List<PlatformView.Stream> streamList = this.streams.streams();
        Map<String, Long> quarantine = quarantine();
        return new PlatformView.Summary(platformFreshness(), now,
                new PlatformView.Runs(counts.total(), counts.committed(), counts.failed(), counts.running(), lastFailure),
                goldPublish(this.meta.lastGoldJob()),
                new PlatformView.Datasets(summaries.size(), count(summaries, DatasetService.FRESH),
                        count(summaries, DatasetService.STALE), count(summaries, DatasetService.NEVER_PUBLISHED)),
                new PlatformView.Streams(streamList.size(), countStreams(streamList, StreamService.HEALTHY),
                        countStreams(streamList, StreamService.DEGRADED), countStreams(streamList, StreamService.DOWN)),
                new PlatformView.Quarantine(quarantine.get("OPEN"), quarantine));
    }

    /** The last {@code publish_gold} job, one row per dataset, as the contract's {@code GoldPublish}. */
    static PlatformView.GoldPublish goldPublish(List<GoldPublishRow> job) {
        if (job.isEmpty()) {
            return new PlatformView.GoldPublish("NEVER", null, null, null, 0, null);
        }
        GoldPublishRow first = job.getFirst();
        List<GoldPublishRow> published = job.stream().filter(row -> row.status().equals("PUBLISHED")).toList();
        Optional<GoldPublishRow> blocked = job.stream().filter(row -> row.status().equals("BLOCKED")).findFirst();
        String status = job.stream().anyMatch(row -> row.status().equals("FAILED")) ? "FAILED"
                : blocked.isPresent() ? "BLOCKED" : "PUBLISHED";
        Instant publishedAt = published.stream().map(GoldPublishRow::finishedAt).max(Instant::compareTo).orElse(null);
        String reason = blocked.map(row -> row.dataset() + ": " + stripBlocked(row.error())).orElse(null);
        String runId = first.pipelineRunId() != null ? first.pipelineRunId() : first.jobId();
        return new PlatformView.GoldPublish(status, runId, publishedAt, first.asOfDate(), published.size(), reason);
    }

    private static @Nullable String stripBlocked(@Nullable String error) {
        return error == null ? null : error.replaceFirst("^BLOCKED:\\s*", "");
    }

    // ------------------------------------------------------------------ runs

    public RunView.Page runs(@Nullable String kind, @Nullable String status, @Nullable String sourceSystem,
            @Nullable String entity, @Nullable String from, @Nullable String to, @Nullable String sort,
            @Nullable Integer page, @Nullable Integer pageSize) {
        Instant start = Filters.instant(from, "from");
        Instant end = Filters.instant(to, "to");
        Filters.ordered(start, end, "to");
        MetaRepository.RunFilter filter = new MetaRepository.RunFilter(
                Filters.oneOf(kind, Filters.RUN_KINDS, "kind"), Filters.oneOf(status, Filters.RUN_STATUSES, "status"),
                blankToNull(sourceSystem), blankToNull(entity), start, end);
        SortOrder order = SortOrder.parse(sort, MetaRepository.RUN_SORT.keySet(), DEFAULT_SORT);
        Paging paging = Paging.of(page, pageSize);
        List<RunView.Summary> items = this.meta.runs(filter, order, paging).stream().map(PlatformService::summary).toList();
        return new RunView.Page(platformFreshness(), items, PageMeta.of(paging, this.meta.countRuns(filter)),
                order.applied());
    }

    public RunView.Detail run(String runId) {
        Run run = this.meta.run(runId)
                .orElseThrow(() -> DataApiException.notFound("RUN_NOT_FOUND", "No run with id " + runId + "."));
        MetaRepository.RunExtras extras = this.meta.extras(run);
        List<QualityView.Rule> dq = this.meta.dqResults(runId).stream().map(this::rule).toList();
        return new RunView.Detail(run.runId(), run.kind(), run.status(), run.sourceSystem(), run.entity(),
                run.startedAt(), run.finishedAt(), run.attempt(), run.rowCount(), ErrorCodes.of(run.error()),
                platformFreshness(), extras.windowStart(), extras.windowEnd(), extras.contractVersion(),
                extras.bytes(), extras.files(), extras.rowsUpserted(), extras.rowsQuarantined(), extras.rowsDropped(),
                extras.fullRebuild(), extras.cursor(), extras.pipelineRunId(), run.error(), dq,
                extras.sourceBatches());
    }

    static RunView.Summary summary(Run run) {
        return new RunView.Summary(run.runId(), run.kind(), run.status(), run.sourceSystem(), run.entity(),
                run.startedAt(), run.finishedAt(), run.attempt(), run.rowCount(), ErrorCodes.of(run.error()));
    }

    // ------------------------------------------------------------------ data quality

    public QualityView quality(@Nullable String entityParam, @Nullable String severityParam) {
        String entity = blankToNull(entityParam);
        String severity = Filters.oneOf(severityParam, Filters.SEVERITIES, "severity");
        List<QualityView.Rule> rules = this.meta.latestDqResults(entity, severity).stream().map(this::rule).toList();
        Map<String, Long> quarantine = quarantine();
        List<QualityView.GateEntity> gate = this.meta.gate().stream()
                .map(row -> gateEntity(row, this.threshold))
                .filter(row -> entity == null || row.entity().equals(entity))
                .toList();
        return new QualityView(platformFreshness(), rules, new QualityView.Quarantine(quarantine.get("OPEN"), quarantine),
                new QualityView.Gate(this.threshold, gate));
    }

    QualityView.Rule rule(DqRow row) {
        return new QualityView.Rule(row.ruleId(), row.entity(), row.sourceSystem(), row.severity(),
                this.rules.check(row.ruleId()), row.passedCount(), row.failedCount(), row.checkedAt(), row.runId(),
                rate(row.failedCount(), row.passedCount() + row.failedCount()));
    }

    /** The gate as §8.5 applies it: blocked when more than the threshold was quarantined. */
    static QualityView.GateEntity gateEntity(GateRow row, double threshold) {
        Double rate = rate(row.rowsQuarantined(), row.rowsUpserted() + row.rowsQuarantined());
        String entity = row.entity().substring(row.entity().indexOf('.') + 1);
        return new QualityView.GateEntity(entity, rate, rate != null && rate > threshold);
    }

    static @Nullable Double rate(long part, long whole) {
        return whole == 0 ? null : Math.round((double) part / whole * 1_000_000d) / 1_000_000d;
    }

    /** Quarantine records by status, all four statuses present (Trino; 503 if it is down). */
    private Map<String, Long> quarantine() {
        Map<String, Long> counted;
        try {
            counted = this.gold.quarantineByStatus();
        }
        catch (DataAccessException exception) {
            throw new UnavailableException("The query engine", exception);
        }
        Map<String, Long> byStatus = new LinkedHashMap<>();
        QUARANTINE_STATUSES.forEach(status -> byStatus.put(status, counted.getOrDefault(status, 0L)));
        return byStatus;
    }

    // ------------------------------------------------------------------ streams

    public PlatformView.StreamList streams() {
        try {
            return new PlatformView.StreamList(platformFreshness(), this.streams.streams());
        }
        catch (DataAccessException exception) {
            throw new UnavailableException("The query engine", exception);
        }
    }

    // ------------------------------------------------------------------ helpers

    /** Platform answers are live: as of today, with the time Gold was last published. */
    private Freshness platformFreshness() {
        return Freshness.of(this.support.today(), this.meta.lastPublishedAt().orElse(null), null);
    }

    private static int count(List<DatasetView.Summary> summaries, String status) {
        return (int) summaries.stream().filter(summary -> summary.status().equals(status)).count();
    }

    private static int countStreams(List<PlatformView.Stream> streams, String status) {
        return (int) streams.stream().filter(stream -> stream.status().equals(status)).count();
    }

    private static @Nullable String blankToNull(@Nullable String value) {
        return value == null || value.isBlank() ? null : value.strip();
    }
}
