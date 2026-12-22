package com.nexus.datalake.dataapi.repository;

import java.math.BigDecimal;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import com.nexus.datalake.dataapi.config.DataSourceConfig;
import com.nexus.datalake.dataapi.domain.Paging;
import com.nexus.datalake.dataapi.domain.SortOrder;

import org.jspecify.annotations.Nullable;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

/**
 * Reads Gold (and the few other tables the {@code data-api} Trino user may see) over Trino.
 * Every method is one or two queries; filters are bound as parameters, and the only names put
 * into SQL text are table names, checked by {@link Sql#table}.
 */
@Repository
public class GoldRepository {

    public record RevenueRow(LocalDate revenueMonth, String policyType, long completedPaymentCount,
            BigDecimal grossRevenue, BigDecimal refunds, BigDecimal netRevenue) {
    }

    public record ClaimsRow(LocalDate filedMonth, String policyType, String claimType, long claimCount,
            BigDecimal totalClaimed, BigDecimal totalApproved, @Nullable BigDecimal approvalRate,
            @Nullable BigDecimal avgProcessingDays, @Nullable BigDecimal p50ProcessingDays,
            @Nullable BigDecimal p90ProcessingDays, long openClaims) {
    }

    public record ClaimOutcome(String policyType, BigDecimal claimAmount, BigDecimal approvedAmount, boolean decided,
            boolean approved, @Nullable Double processingDays, boolean open) {
    }

    public record DelinquencyRow(LocalDate asOfDate, long customerId, long policyId, long paymentId,
            BigDecimal amount, int daysOverdue, String agingBucket, @Nullable String policyType) {
    }

    public record BucketTotal(String bucket, long paymentCount, BigDecimal amount) {
    }

    public record Customer360Row(long customerId, String fullName, @Nullable String emailMasked, String countryCode,
            @Nullable String region, long activePolicyCount, BigDecimal totalAnnualPremium, BigDecimal lifetimePaid,
            BigDecimal outstandingAmount, BigDecimal overdueAmount, long claimCount, BigDecimal totalClaimed,
            @Nullable Instant lastPaymentAt, boolean activeCustomer) {
    }

    /** The delinquency sort fields of the contract, and their columns. */
    public static final Map<String, String> DELINQUENCY_SORT = Map.of("daysOverdue", "days_overdue", "amount", "amount");

    private final JdbcClient trino;

    public GoldRepository(@Qualifier(DataSourceConfig.GOLD) JdbcClient trino) {
        this.trino = trino;
    }

    /** The Gold tables that exist; a dataset never published has no table yet. */
    public Set<String> tables() {
        return new HashSet<>(this.trino
                .sql("SELECT table_name FROM lake.information_schema.tables WHERE table_schema = 'gold'")
                .query(String.class)
                .list());
    }

    /** The current snapshot of each of {@code datasets} that exists, in one query. */
    public Map<String, GoldSnapshot> snapshots(Collection<String> datasets) {
        Set<String> existing = tables();
        List<String> parts = datasets.stream().filter(existing::contains).map(GoldRepository::snapshotSql).toList();
        Map<String, GoldSnapshot> snapshots = new LinkedHashMap<>();
        if (parts.isEmpty()) {
            return snapshots;
        }
        this.trino.sql(String.join("\nUNION ALL\n", parts))
                .query((rs, n) -> new GoldSnapshot(rs.getString("dataset"), rs.getString("snapshot_id"),
                        Instant.ofEpochMilli(rs.getLong("committed_ms")), date(rs.getString("as_of")),
                        longOrNull(rs.getString("total_records"))))
                .list()
                .forEach(snapshot -> snapshots.put(snapshot.dataset(), snapshot));
        return snapshots;
    }

    public Optional<GoldSnapshot> snapshot(String dataset) {
        return Optional.ofNullable(snapshots(List.of(dataset)).get(dataset));
    }

    private static String snapshotSql(String dataset) {
        String table = Sql.table(dataset);
        return """
                SELECT '%1$s' AS dataset, CAST(s.snapshot_id AS varchar) AS snapshot_id,
                       CAST(to_unixtime(s.committed_at) * 1000 AS bigint) AS committed_ms,
                       element_at(s.summary, 'edl.as-of-date') AS as_of,
                       element_at(s.summary, 'total-records') AS total_records
                  FROM lake.gold."%1$s$refs" r
                  JOIN lake.gold."%1$s$snapshots" s ON s.snapshot_id = r.snapshot_id
                 WHERE r.name = 'main'""".formatted(table);
    }

    // ------------------------------------------------------------------ revenue (Q2)

    public List<RevenueRow> revenue(@Nullable LocalDate from, @Nullable LocalDate to, @Nullable String policyType) {
        Where where = new Where().add(from, "revenue_month >= ?", sqlDate(from))
                .add(to, "revenue_month <= ?", sqlDate(to))
                .add(policyType, "policy_type = ?", policyType);
        return where.bind(this.trino.sql("""
                SELECT revenue_month, policy_type, completed_payment_count, gross_revenue, refunds, net_revenue
                  FROM lake.gold.monthly_revenue_v2""" + where.sql() + " ORDER BY revenue_month, policy_type"))
                .query((rs, n) -> new RevenueRow(rs.getDate(1).toLocalDate(), rs.getString(2), rs.getLong(3),
                        rs.getBigDecimal(4), rs.getBigDecimal(5), rs.getBigDecimal(6)))
                .list();
    }

    // ------------------------------------------------------------------ claims (Q3, Q4)

    public List<ClaimsRow> claims(@Nullable LocalDate month, @Nullable String policyType) {
        Where where = claimsWhere(month, policyType);
        return where.bind(this.trino.sql("""
                SELECT filed_month, policy_type, claim_type, claim_count, total_claimed, total_approved,
                       approval_rate, avg_processing_days, p50_processing_days, p90_processing_days, open_claims
                  FROM lake.gold.claims_analytics""" + where.sql()
                + " ORDER BY filed_month, policy_type, claim_type"))
                .query((rs, n) -> new ClaimsRow(rs.getDate(1).toLocalDate(), rs.getString(2), rs.getString(3),
                        rs.getLong(4), rs.getBigDecimal(5), rs.getBigDecimal(6), rs.getBigDecimal(7),
                        rs.getBigDecimal(8), rs.getBigDecimal(9), rs.getBigDecimal(10), rs.getLong(11)))
                .list();
    }

    /** The claims behind {@link #claims}, one row each, for totals across its rows. */
    public List<ClaimOutcome> claimOutcomes(@Nullable LocalDate month, @Nullable String policyType) {
        Where where = claimsWhere(month, policyType);
        return where.bind(this.trino.sql("""
                SELECT policy_type, claim_amount, approved_amount, is_decided, is_approved, processing_days, is_open
                  FROM lake.gold.claim_outcomes""" + where.sql()))
                .query((rs, n) -> new ClaimOutcome(rs.getString(1), rs.getBigDecimal(2), rs.getBigDecimal(3),
                        rs.getBoolean(4), rs.getBoolean(5), doubleOrNull(rs, 6), rs.getBoolean(7)))
                .list();
    }

    private static Where claimsWhere(@Nullable LocalDate month, @Nullable String policyType) {
        return new Where().add(month, "filed_month = ?", sqlDate(month))
                .add(policyType, "policy_type = ?", policyType);
    }

    // ------------------------------------------------------------------ delinquency (Q5)

    /**
     * The latest snapshot day at or before {@code day} (any day when null). A day with nothing
     * overdue has no rows but still has a snapshot, so both the data and the snapshot summaries
     * are asked; snapshot summaries alone are not enough once old snapshots expire.
     */
    public Optional<LocalDate> delinquencyDay(@Nullable LocalDate day) {
        String limit = day == null ? "" : " WHERE as_of_date <= ?";
        var dataQuery = this.trino.sql("SELECT max(as_of_date) FROM lake.gold.payment_delinquency" + limit);
        if (day != null) {
            dataQuery = dataQuery.param(Date.valueOf(day));
        }
        LocalDate inData = dataQuery.query((rs, n) -> rs.getDate(1) == null ? null : rs.getDate(1).toLocalDate())
                .optional().orElse(null);
        String snapshotLimit = day == null ? "" : " WHERE element_at(summary, 'edl.as-of-date') <= ?";
        var snapshotQuery = this.trino.sql("SELECT max(element_at(summary, 'edl.as-of-date')) "
                + "FROM lake.gold.\"payment_delinquency$snapshots\"" + snapshotLimit);
        if (day != null) {
            snapshotQuery = snapshotQuery.param(day.toString());
        }
        LocalDate inSnapshots = snapshotQuery.query((rs, n) -> date(rs.getString(1))).optional().orElse(null);
        if (inData == null) {
            return Optional.ofNullable(inSnapshots);
        }
        return Optional.of(inSnapshots == null || inData.isAfter(inSnapshots) ? inData : inSnapshots);
    }

    public List<DelinquencyRow> delinquency(LocalDate day, @Nullable String bucket, @Nullable String policyType,
            SortOrder sort, Paging paging) {
        Where where = delinquencyWhere(day, bucket, policyType);
        String order = " ORDER BY " + DELINQUENCY_SORT.get(sort.field()) + " " + sort.direction() + ", payment_id ASC"
                + " OFFSET " + paging.offset() + " LIMIT " + paging.pageSize();
        return where.bind(this.trino.sql("""
                SELECT as_of_date, customer_id, policy_id, payment_id, amount, days_overdue, aging_bucket, policy_type
                  FROM lake.gold.payment_delinquency""" + where.sql() + order))
                .query((rs, n) -> new DelinquencyRow(rs.getDate(1).toLocalDate(), rs.getLong(2), rs.getLong(3),
                        rs.getLong(4), rs.getBigDecimal(5), rs.getInt(6), rs.getString(7), rs.getString(8)))
                .list();
    }

    public long delinquencyCount(LocalDate day, @Nullable String bucket, @Nullable String policyType) {
        Where where = delinquencyWhere(day, bucket, policyType);
        return where.bind(this.trino.sql("SELECT count(*) FROM lake.gold.payment_delinquency" + where.sql()))
                .query(Long.class)
                .single();
    }

    /** The whole day's overdue payments per bucket, whatever the filters. */
    public List<BucketTotal> delinquencyBuckets(LocalDate day) {
        return this.trino.sql("""
                SELECT aging_bucket, count(*), sum(amount)
                  FROM lake.gold.payment_delinquency
                 WHERE as_of_date = ?
                 GROUP BY aging_bucket""")
                .param(Date.valueOf(day))
                .query((rs, n) -> new BucketTotal(rs.getString(1), rs.getLong(2), rs.getBigDecimal(3)))
                .list();
    }

    private static Where delinquencyWhere(LocalDate day, @Nullable String bucket, @Nullable String policyType) {
        return new Where().add(day, "as_of_date = ?", Date.valueOf(day))
                .add(bucket, "aging_bucket = ?", bucket)
                .add(policyType, "policy_type = ?", policyType);
    }

    // ------------------------------------------------------------------ customer 360 (Q1)

    public Optional<Customer360Row> customer360(long customerId) {
        return this.trino.sql("""
                SELECT customer_id, full_name, email_masked, country_code, region, active_policy_count,
                       total_annual_premium, lifetime_paid, outstanding_amount, overdue_amount, claim_count,
                       total_claimed, CAST(to_unixtime(last_payment_at) * 1000 AS bigint), is_active_customer
                  FROM lake.gold.customer_360
                 WHERE customer_id = ?""")
                .param(customerId)
                .query((rs, n) -> new Customer360Row(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4),
                        rs.getString(5), rs.getLong(6), rs.getBigDecimal(7), rs.getBigDecimal(8), rs.getBigDecimal(9),
                        rs.getBigDecimal(10), rs.getLong(11), rs.getBigDecimal(12), instantOrNull(rs, 13),
                        rs.getBoolean(14)))
                .optional();
    }

    // ------------------------------------------------------------------ platform

    /** Quarantine records by {@code resolution_status}, over every Silver quarantine table (§8.4). */
    public Map<String, Long> quarantineByStatus() {
        List<String> tables = this.trino.sql("""
                SELECT table_name FROM lake.information_schema.tables
                 WHERE table_schema = 'silver' AND table_name LIKE 'quarantine\\_%' ESCAPE '\\'""")
                .query(String.class)
                .list();
        Map<String, Long> counts = new LinkedHashMap<>();
        if (tables.isEmpty()) {
            return counts;
        }
        String sql = tables.stream()
                .map(table -> "SELECT resolution_status FROM lake.silver.\"" + Sql.table(table) + "\"")
                .collect(Collectors.joining("\nUNION ALL\n", "SELECT resolution_status, count(*) FROM (\n",
                        "\n) GROUP BY resolution_status"));
        this.trino.sql(sql).query((rs, n) -> Map.entry(rs.getString(1), rs.getLong(2))).list()
                .forEach(entry -> counts.put(entry.getKey(), entry.getValue()));
        return counts;
    }

    /**
     * When a stream last committed to its Bronze table; empty if it never did. The stream job
     * creates its table on its first start, so before that the table does not exist: also
     * empty, not an error that would turn the platform summary into a 503.
     */
    public Optional<Instant> lastBronzeCommit(String table) {
        long found = this.trino.sql("""
                SELECT count(*) FROM lake.information_schema.tables
                 WHERE table_schema = 'bronze' AND table_name = ?""")
                .param(table)
                .query(Long.class)
                .single();
        if (found == 0) {
            return Optional.empty();
        }
        return this.trino.sql("SELECT CAST(to_unixtime(max(committed_at)) * 1000 AS bigint) FROM lake.bronze.\""
                + Sql.table(table) + "$snapshots\"")
                .query((rs, n) -> instantOrNull(rs, 1))
                .optional();
    }

    // ------------------------------------------------------------------ helpers

    private static @Nullable LocalDate date(@Nullable String value) {
        return value == null || value.isBlank() ? null : LocalDate.parse(value);
    }

    private static @Nullable Long longOrNull(@Nullable String value) {
        return value == null || value.isBlank() ? null : Long.valueOf(value);
    }

    private static @Nullable Double doubleOrNull(ResultSet rs, int column) throws SQLException {
        double value = rs.getDouble(column);
        return rs.wasNull() ? null : value;
    }

    private static @Nullable Instant instantOrNull(ResultSet rs, int column) throws SQLException {
        long millis = rs.getLong(column);
        return rs.wasNull() ? null : Instant.ofEpochMilli(millis);
    }

    private static @Nullable Date sqlDate(@Nullable LocalDate day) {
        return day == null ? null : Date.valueOf(day);
    }

    /** Conditions for the filters that were given, and their parameters in order. */
    static final class Where {

        private final List<String> clauses = new ArrayList<>();

        private final List<Object> params = new ArrayList<>();

        Where add(@Nullable Object given, String clause, @Nullable Object param) {
            if (given != null) {
                this.clauses.add(clause);
                this.params.add(param);
            }
            return this;
        }

        String sql() {
            return this.clauses.isEmpty() ? "" : " WHERE " + String.join(" AND ", this.clauses);
        }

        JdbcClient.StatementSpec bind(JdbcClient.StatementSpec spec) {
            JdbcClient.StatementSpec bound = spec;
            for (Object param : this.params) {
                bound = bound.param(param);
            }
            return bound;
        }
    }
}
