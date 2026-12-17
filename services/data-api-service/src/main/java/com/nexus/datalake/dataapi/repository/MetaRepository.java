package com.nexus.datalake.dataapi.repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.nexus.datalake.dataapi.config.DataSourceConfig;
import com.nexus.datalake.dataapi.domain.Paging;
import com.nexus.datalake.dataapi.domain.SortOrder;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import org.jspecify.annotations.Nullable;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Reads {@code platform_meta} as {@code platform_extract} (SELECT only): Bronze batches and
 * Silver runs, DQ results and Gold publishes.
 */
@Repository
public class MetaRepository {

    /** One run, Bronze or Silver, in the shape both share. */
    public record Run(String runId, String kind, String status, String sourceSystem, String entity, Instant startedAt,
            @Nullable Instant finishedAt, int attempt, @Nullable Long rowCount, @Nullable String error) {
    }

    /** What only one of the two run tables records. */
    public record RunExtras(@Nullable Instant windowStart, @Nullable Instant windowEnd,
            @Nullable Integer contractVersion, @Nullable Long bytes, @Nullable Integer files,
            @Nullable Long rowsUpserted, @Nullable Long rowsQuarantined, @Nullable Long rowsDropped,
            @Nullable Boolean fullRebuild, @Nullable String cursor, @Nullable String pipelineRunId,
            @Nullable List<String> sourceBatches) {
    }

    public record RunFilter(@Nullable String kind, @Nullable String status, @Nullable String sourceSystem,
            @Nullable String entity, @Nullable Instant from, @Nullable Instant to) {
    }

    public record DqRow(String runId, String sourceSystem, String entity, String ruleId, String severity,
            long passedCount, long failedCount, Instant checkedAt) {
    }

    /** The rows the DQ gate weighs for an entity's latest committed Silver run (§8.5). */
    public record GateRow(String entity, long rowsUpserted, long rowsQuarantined) {
    }

    public record GoldPublishRow(String jobId, String dataset, LocalDate asOfDate, String status, Instant finishedAt,
            @Nullable String snapshotId, @Nullable String error, @Nullable String pipelineRunId) {
    }

    public record RunCounts(long total, long committed, long failed, long running) {
    }

    /** The contract's sort fields, and their columns. */
    public static final Map<String, String> RUN_SORT = Map.of("startedAt", "started_at", "finishedAt", "finished_at",
            "status", "status");

    /** Both run tables in one shape; a Silver entity is {@code <source>.<entity>} and runs once. */
    private static final String RUNS = """
            WITH runs AS (
                SELECT batch_id AS run_id, 'BRONZE_BATCH' AS kind, status, source_system, source_entity AS entity,
                       started_at, finished_at, attempt, row_count, error
                  FROM batch_runs
                UNION ALL
                SELECT run_id, 'SILVER', status, split_part(entity, '.', 1), split_part(entity, '.', 2),
                       started_at, finished_at, 1, rows_upserted, error
                  FROM silver_runs
            )
            """;

    private static final String RUN_COLUMNS =
            "run_id, kind, status, source_system, entity, started_at, finished_at, attempt, row_count, error";

    private static final String LATEST_SILVER = """
            WITH latest AS (
                SELECT DISTINCT ON (entity) run_id, entity, started_at
                  FROM silver_runs
                 WHERE status = 'COMMITTED'
                 ORDER BY entity, started_at DESC
            )
            """;

    private static final TypeReference<List<String>> STRINGS = new TypeReference<>() { };

    private static final TypeReference<Map<String, Long>> COUNTS = new TypeReference<>() { };

    private final JdbcClient meta;

    private final ObjectMapper objectMapper;

    public MetaRepository(@Qualifier(DataSourceConfig.META) JdbcClient meta, ObjectMapper objectMapper) {
        this.meta = meta;
        this.objectMapper = objectMapper;
    }

    // ------------------------------------------------------------------ runs

    public List<Run> runs(RunFilter filter, SortOrder sort, Paging paging) {
        Filter where = where(filter);
        String order = " ORDER BY " + RUN_SORT.get(sort.field()) + " " + sort.direction() + " NULLS LAST, run_id"
                + " LIMIT " + paging.pageSize() + " OFFSET " + paging.offset();
        return where.bind(this.meta.sql(RUNS + "SELECT " + RUN_COLUMNS + " FROM runs" + where.sql() + order))
                .query(MetaRepository::run)
                .list();
    }

    public long countRuns(RunFilter filter) {
        Filter where = where(filter);
        return where.bind(this.meta.sql(RUNS + "SELECT count(*) FROM runs" + where.sql())).query(Long.class).single();
    }

    public Optional<Run> run(String runId) {
        return this.meta.sql(RUNS + "SELECT " + RUN_COLUMNS + " FROM runs WHERE run_id = :id ORDER BY kind LIMIT 1")
                .param("id", runId)
                .query(MetaRepository::run)
                .optional();
    }

    public RunExtras extras(Run run) {
        if (run.kind().equals("BRONZE_BATCH")) {
            return this.meta.sql("""
                    SELECT window_start, window_end, contract_version, bytes,
                           CASE WHEN jsonb_typeof(files) = 'array' THEN jsonb_array_length(files) END,
                           cursor, pipeline_run_id
                      FROM batch_runs WHERE batch_id = :id""")
                    .param("id", run.runId())
                    .query((rs, n) -> new RunExtras(instant(rs, 1), instant(rs, 2), integer(rs, 3), longValue(rs, 4),
                            integer(rs, 5), null, null, null, null, rs.getString(6), rs.getString(7), null))
                    .single();
        }
        return this.meta.sql("""
                SELECT rows_upserted, rows_quarantined, rows_dropped, full_rebuild, source_batches::text
                  FROM silver_runs WHERE run_id = :id""")
                .param("id", run.runId())
                .query((rs, n) -> new RunExtras(null, null, null, null, null, longValue(rs, 1), longValue(rs, 2),
                        longValue(rs, 3), rs.getBoolean(4), null, null, strings(rs.getString(5))))
                .single();
    }

    /** Run counts since {@code since}, by status. */
    public RunCounts runCounts(Instant since) {
        return this.meta.sql(RUNS + """
                SELECT count(*), count(*) FILTER (WHERE status = 'COMMITTED'), count(*) FILTER (WHERE status = 'FAILED'),
                       count(*) FILTER (WHERE status = 'RUNNING')
                  FROM runs WHERE started_at >= :since""")
                .param("since", utc(since))
                .query((rs, n) -> new RunCounts(rs.getLong(1), rs.getLong(2), rs.getLong(3), rs.getLong(4)))
                .single();
    }

    public Optional<Run> lastFailure(Instant since) {
        return this.meta.sql(RUNS + "SELECT " + RUN_COLUMNS
                + " FROM runs WHERE status = 'FAILED' AND started_at >= :since ORDER BY started_at DESC, run_id LIMIT 1")
                .param("since", utc(since))
                .query(MetaRepository::run)
                .optional();
    }

    private static Filter where(RunFilter filter) {
        return new Filter().add(filter.kind(), "kind = :kind", "kind")
                .add(filter.status(), "status = :status", "status")
                .add(filter.sourceSystem(), "source_system = :sourceSystem", "sourceSystem")
                .add(filter.entity(), "entity = :entity", "entity")
                .add(filter.from() == null ? null : utc(filter.from()), "started_at >= :from", "from")
                .add(filter.to() == null ? null : utc(filter.to()), "started_at < :to", "to");
    }

    // ------------------------------------------------------------------ data quality

    /** The rule results of one run (§8.6). */
    public List<DqRow> dqResults(String runId) {
        return this.meta.sql("""
                SELECT run_id, source_system, source_entity, rule_id, severity, passed_count, failed_count, checked_at
                  FROM dq_results WHERE run_id = :id ORDER BY rule_id""")
                .param("id", runId)
                .query(MetaRepository::dq)
                .list();
    }

    /** The rule results of each entity's latest committed Silver run. */
    public List<DqRow> latestDqResults(@Nullable String entity, @Nullable String severity) {
        Filter where = new Filter().add(entity, "d.source_entity = :entity", "entity")
                .add(severity, "d.severity = :severity", "severity");
        return where.bind(this.meta.sql(LATEST_SILVER + """
                SELECT d.run_id, d.source_system, d.source_entity, d.rule_id, d.severity, d.passed_count,
                       d.failed_count, d.checked_at
                  FROM dq_results d JOIN latest l ON l.run_id = d.run_id""" + where.sql()
                + " ORDER BY d.source_system, d.source_entity, d.rule_id"))
                .query(MetaRepository::dq)
                .list();
    }

    /**
     * The gate's rows per entity, as {@code store.latest_silver_run} counts them: a stream's
     * runs are summed over the 24 hours before its latest one, the span a daily batch covers.
     */
    public List<GateRow> gate() {
        return this.meta.sql(LATEST_SILVER + """
                SELECT l.entity, coalesce(sum(r.rows_upserted), 0)::bigint, coalesce(sum(r.rows_quarantined), 0)::bigint
                  FROM latest l
                  JOIN silver_runs r
                    ON r.run_id = l.run_id
                    OR (l.run_id LIKE 'stream\\_%' AND r.run_id LIKE 'stream\\_%'
                        AND r.entity = l.entity AND r.status = 'COMMITTED'
                        AND r.started_at > l.started_at - interval '24 hours')
                 GROUP BY l.entity
                 ORDER BY l.entity""")
                .query((rs, n) -> new GateRow(rs.getString(1), rs.getLong(2), rs.getLong(3)))
                .list();
    }

    // ------------------------------------------------------------------ Gold publishes

    /** Every dataset row of the latest {@code publish_gold} job; empty if Gold was never published. */
    public List<GoldPublishRow> lastGoldJob() {
        return this.meta.sql("""
                SELECT job_id, dataset, as_of_date, status, finished_at, snapshot_id::text, error, pipeline_run_id
                  FROM gold_publishes
                 WHERE job_id = (SELECT job_id FROM gold_publishes ORDER BY finished_at DESC LIMIT 1)
                 ORDER BY dataset""")
                .query((rs, n) -> new GoldPublishRow(rs.getString(1), rs.getString(2), rs.getDate(3).toLocalDate(),
                        rs.getString(4), rs.getTimestamp(5).toInstant(), rs.getString(6), rs.getString(7),
                        rs.getString(8)))
                .list();
    }

    /** When Gold was last published, whatever the dataset. */
    public Optional<Instant> lastPublishedAt() {
        return this.meta.sql("SELECT max(finished_at) FROM gold_publishes WHERE status = 'PUBLISHED'")
                .query((rs, n) -> instant(rs, 1))
                .optional();
    }

    /** What each dataset's latest successful publish left out, by label (A4). */
    public Map<String, Map<String, Long>> exclusions() {
        Map<String, Map<String, Long>> byDataset = new LinkedHashMap<>();
        this.meta.sql("""
                SELECT DISTINCT ON (dataset) dataset, excluded::text
                  FROM gold_publishes
                 WHERE status = 'PUBLISHED'
                 ORDER BY dataset, finished_at DESC""")
                .query((rs, n) -> Map.entry(rs.getString(1), counts(rs.getString(2))))
                .list()
                .forEach(entry -> byDataset.put(entry.getKey(), entry.getValue()));
        return byDataset;
    }

    // ------------------------------------------------------------------ helpers

    private static Run run(ResultSet rs, int row) throws SQLException {
        return new Run(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getString(5),
                rs.getTimestamp(6).toInstant(), instant(rs, 7), rs.getInt(8), longValue(rs, 9), rs.getString(10));
    }

    private static DqRow dq(ResultSet rs, int row) throws SQLException {
        return new DqRow(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4), rs.getString(5),
                rs.getLong(6), rs.getLong(7), rs.getTimestamp(8).toInstant());
    }

    /** An instant as {@code timestamptz}, whatever the JVM's time zone. */
    private static @Nullable OffsetDateTime utc(@Nullable Instant instant) {
        return instant == null ? null : OffsetDateTime.ofInstant(instant, ZoneOffset.UTC);
    }

    private static @Nullable Instant instant(ResultSet rs, int column) throws SQLException {
        Timestamp value = rs.getTimestamp(column);
        return value == null ? null : value.toInstant();
    }

    private static @Nullable Long longValue(ResultSet rs, int column) throws SQLException {
        long value = rs.getLong(column);
        return rs.wasNull() ? null : value;
    }

    private static @Nullable Integer integer(ResultSet rs, int column) throws SQLException {
        int value = rs.getInt(column);
        return rs.wasNull() ? null : value;
    }

    private @Nullable List<String> strings(@Nullable String json) {
        return json == null ? null : this.objectMapper.readValue(json, STRINGS);
    }

    private Map<String, Long> counts(@Nullable String json) {
        return json == null ? Map.of() : this.objectMapper.readValue(json, COUNTS);
    }

    /** Named conditions for the filters that were given. */
    static final class Filter {

        private final List<String> clauses = new ArrayList<>();

        private final Map<String, Object> params = new LinkedHashMap<>();

        Filter add(@Nullable Object value, String clause, String name) {
            if (value != null) {
                this.clauses.add(clause);
                this.params.put(name, value);
            }
            return this;
        }

        String sql() {
            return this.clauses.isEmpty() ? "" : " WHERE " + String.join(" AND ", this.clauses);
        }

        JdbcClient.StatementSpec bind(JdbcClient.StatementSpec spec) {
            return spec.params(this.params);
        }
    }
}
