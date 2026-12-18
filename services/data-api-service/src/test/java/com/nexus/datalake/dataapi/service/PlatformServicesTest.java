package com.nexus.datalake.dataapi.service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.nexus.datalake.dataapi.cache.GoldCache;
import com.nexus.datalake.dataapi.cache.TrinoAvailableEvent;
import com.nexus.datalake.dataapi.config.DataApiProperties;
import com.nexus.datalake.dataapi.domain.FreshnessPolicy;
import com.nexus.datalake.dataapi.domain.Paging;
import com.nexus.datalake.dataapi.domain.SortOrder;
import com.nexus.datalake.dataapi.error.BadFilterException;
import com.nexus.datalake.dataapi.error.DataApiException;
import com.nexus.datalake.dataapi.error.UnavailableException;
import com.nexus.datalake.dataapi.repository.ConnectClient;
import com.nexus.datalake.dataapi.repository.ConnectClient.ConnectorState;
import com.nexus.datalake.dataapi.repository.GoldRepository;
import com.nexus.datalake.dataapi.repository.GoldSnapshot;
import com.nexus.datalake.dataapi.repository.MetaRepository;
import com.nexus.datalake.dataapi.repository.MetaRepository.DqRow;
import com.nexus.datalake.dataapi.repository.MetaRepository.GateRow;
import com.nexus.datalake.dataapi.repository.MetaRepository.GoldPublishRow;
import com.nexus.datalake.dataapi.repository.MetaRepository.Run;
import com.nexus.datalake.dataapi.repository.MetaRepository.RunExtras;
import com.nexus.datalake.dataapi.repository.MetaRepository.RunFilter;
import com.nexus.datalake.dataapi.repository.PrometheusClient;
import com.nexus.datalake.dataapi.view.DatasetView;
import com.nexus.datalake.dataapi.view.PlatformView;
import com.nexus.datalake.dataapi.view.QualityView;
import com.nexus.datalake.dataapi.view.RunView;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import org.springframework.dao.QueryTimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** The catalogue, the streams and the platform answers. */
class PlatformServicesTest {

    static final Instant NOW = Instant.parse("2026-12-17T10:00:00Z");

    final GoldRepository gold = mock(GoldRepository.class);

    final MetaRepository meta = mock(MetaRepository.class);

    final ConnectClient connect = mock(ConnectClient.class);

    final ConnectorWatcher watcher = new ConnectorWatcher(this.connect);

    final PrometheusClient prometheus = mock(PrometheusClient.class);

    final StreamLagWatcher lagWatcher = new StreamLagWatcher(this.prometheus);

    final Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);

    final FreshnessPolicy policy = new FreshnessPolicy(Duration.ofHours(48));

    final Catalogue catalogue = new Catalogue(JsonMapper.builder().build());

    final DataApiProperties properties = new DataApiProperties(Duration.ofHours(48), Duration.ofHours(24), 100, 0.05,
            "src/test/resources/rules", Duration.ofMinutes(15), new DataApiProperties.Connect("http://connect", Duration.ofSeconds(1)),
            new DataApiProperties.Prometheus("http://prometheus", Duration.ofSeconds(1)), null, null);

    GoldSupport support;

    DatasetService datasets;

    StreamService streams;

    PlatformService platform;

    @BeforeEach
    void setUp() {
        this.support = new GoldSupport(this.gold, this.meta, this.policy, this.clock);
        this.datasets = new DatasetService(this.catalogue, this.gold, this.meta, this.support,
                new GoldCache(Duration.ofHours(24), 100), this.policy, this.clock);
        this.streams = new StreamService(this.watcher, this.lagWatcher, this.gold, this.properties, this.clock);
        this.platform = new PlatformService(this.meta, this.gold, this.datasets, this.streams,
                new RuleCatalogue(this.properties), this.support, this.properties, this.clock);
        when(this.meta.lastPublishedAt()).thenReturn(Optional.of(NOW.minus(Duration.ofHours(8))));
    }

    static GoldSnapshot snapshot(String dataset, Duration age) {
        return new GoldSnapshot(dataset, "9" + dataset.length(), NOW.minus(age), LocalDate.parse("2026-12-17"), 5L);
    }

    // ---- catalogue ----

    @Test
    void theCatalogueComesFromTheDataDictionary() {
        assertThat(this.catalogue.names()).contains("customer_360", "monthly_revenue_v2", "claim_outcomes",
                "payment_delinquency", "monthly_revenue");
        Catalogue.Entry revenue = this.catalogue.find("monthly_revenue_v2").orElseThrow();
        assertThat(revenue.datasetVersion()).isEqualTo(2);
        assertThat(revenue.columns()).extracting(Catalogue.Column::name).contains("net_revenue");
        assertThat(this.catalogue.find("monthly_revenue").orElseThrow().supersededBy()).isEqualTo("monthly_revenue_v2");
        assertThat(this.catalogue.find("nope")).isEmpty();
    }

    @Test
    void eachDatasetIsFreshStaleOrNeverPublished() {
        when(this.gold.snapshots(anyCollection())).thenReturn(Map.of(
                "monthly_revenue_v2", snapshot("monthly_revenue_v2", Duration.ofHours(8)),
                "customer_360", snapshot("customer_360", Duration.ofHours(60))));
        when(this.meta.exclusions()).thenReturn(Map.of("monthly_revenue_v2", Map.of("excluded_payments", 3L)));
        DatasetView.ListView list = this.datasets.list();
        Map<String, DatasetView.Summary> byName = list.items().stream()
                .collect(java.util.stream.Collectors.toMap(DatasetView.Summary::name, summary -> summary));
        assertThat(byName.get("monthly_revenue_v2").status()).isEqualTo(DatasetService.FRESH);
        assertThat(byName.get("monthly_revenue_v2").exclusions()).hasSize(1);
        assertThat(byName.get("monthly_revenue_v2").rowCount()).isEqualTo(5L);
        assertThat(byName.get("customer_360").status()).isEqualTo(DatasetService.STALE);
        assertThat(byName.get("customer_360").freshness().stale()).isTrue();
        assertThat(byName.get("claim_outcomes").status()).isEqualTo(DatasetService.NEVER_PUBLISHED);
        assertThat(byName.get("claim_outcomes").rowCount()).isNull();
        assertThat(list.freshness().publishedAt()).isEqualTo(NOW.minus(Duration.ofHours(8)));
        assertThat(list.freshness().stale()).isFalse();
    }

    @Test
    void oneDatasetCarriesItsColumnsAndAnUnknownOneIs404() {
        when(this.gold.snapshots(anyCollection())).thenReturn(Map.of());
        DatasetView dataset = this.datasets.get("payment_delinquency");
        assertThat(dataset.summary().qualifiedName()).isEqualTo("lake.gold.payment_delinquency");
        assertThat(dataset.keyColumns()).containsExactly("as_of_date", "payment_id");
        assertThat(dataset.partitioning()).isEqualTo("as_of_date");
        assertThat(dataset.columns()).extracting(Catalogue.Column::name).contains("policy_type");
        assertThat(this.datasets.list().freshness().publishedAt()).isNull();
        assertThatThrownBy(() -> this.datasets.get("nope")).isInstanceOfSatisfying(DataApiException.class,
                e -> assertThat(e.getCode()).isEqualTo("DATASET_NOT_FOUND"));
    }

    // ---- streams ----

    @Test
    void aStreamIsAsHealthyAsItsWorstCheck() {
        when(this.connect.state("payments-cdc")).thenReturn(new ConnectorState(true, "RUNNING", List.of("RUNNING")));
        when(this.connect.state("policy-outbox")).thenReturn(ConnectorState.unreachable());
        this.watcher.poll();
        when(this.gold.lastBronzeCommit("payments_cdc")).thenReturn(Optional.of(NOW.minus(Duration.ofMinutes(2))));
        when(this.gold.lastBronzeCommit("policy_events")).thenReturn(Optional.of(NOW.minus(Duration.ofHours(2))));
        List<PlatformView.Stream> list = this.streams.streams();
        assertThat(list).extracting(PlatformView.Stream::status).containsExactly(StreamService.HEALTHY, StreamService.DOWN);
        assertThat(list.getFirst().lastProgressAt()).isEqualTo(NOW.minus(Duration.ofMinutes(2)));
        assertThat(list.getFirst().consumerLagEvents()).isNull();
        assertThat(list.get(1).checks()).extracting(PlatformView.Check::status)
                .containsExactly(StreamService.DOWN, StreamService.DEGRADED);
    }

    @Test
    void consumerLagComesFromTheLastPrometheusPoll() {
        when(this.connect.state(any())).thenReturn(new ConnectorState(true, "RUNNING", List.of("RUNNING")));
        when(this.gold.lastBronzeCommit(any())).thenReturn(Optional.of(NOW));
        assertThat(this.streams.streams().getFirst().consumerLagEvents()).isNull();

        when(this.prometheus.streamLag("stream_payments_cdc")).thenReturn(Optional.of(42L));
        when(this.prometheus.streamLag("stream_policy_events")).thenReturn(Optional.empty());
        this.lagWatcher.poll();
        List<PlatformView.Stream> list = this.streams.streams();
        assertThat(list.getFirst().consumerLagEvents()).isEqualTo(42L);
        assertThat(list.get(1).consumerLagEvents()).isNull();

        when(this.prometheus.streamLag("stream_payments_cdc")).thenReturn(Optional.empty());
        this.lagWatcher.poll();
        assertThat(this.streams.streams().getFirst().consumerLagEvents()).isNull();
    }

    @Test
    void connectorStatesMapToTheContract() {
        assertThat(StreamService.connectorCheck("c", new ConnectorState(true, "RUNNING", List.of("RUNNING", "FAILED")))
                .status()).isEqualTo(StreamService.DEGRADED);
        assertThat(StreamService.connectorCheck("c", new ConnectorState(true, "FAILED", List.of())).status())
                .isEqualTo(StreamService.DOWN);
        assertThat(StreamService.connectorCheck("c", new ConnectorState(true, "PAUSED", List.of("PAUSED"))).status())
                .isEqualTo(StreamService.DOWN);
        assertThat(StreamService.commitCheck("t", null, NOW, Duration.ofMinutes(15)).status())
                .isEqualTo(StreamService.DEGRADED);
    }

    @Test
    void aRequestReadsTheConnectorsLastPollAndNeverAsksConnect() {
        when(this.gold.lastBronzeCommit(any())).thenReturn(Optional.of(NOW));
        List<PlatformView.Stream> before = this.streams.streams();
        assertThat(before).extracting(PlatformView.Stream::status).containsOnly(StreamService.DEGRADED);
        assertThat(before.getFirst().checks().getFirst().detail()).contains("not been checked yet");
        verify(this.connect, never()).state(any());

        when(this.connect.state(any())).thenReturn(new ConnectorState(true, "RUNNING", List.of("RUNNING")));
        this.watcher.poll();
        assertThat(this.streams.streams()).extracting(PlatformView.Stream::status).containsOnly(StreamService.HEALTHY);
        verify(this.connect).state("payments-cdc");
        verify(this.connect).state("policy-outbox");
    }

    @Test
    void anUnreachableConnectIsDownNotUnchecked() {
        assertThat(ConnectorState.notChecked().checked()).isFalse();
        assertThat(ConnectorState.unreachable().checked()).isTrue();
        assertThat(StreamService.connectorCheck("c", ConnectorState.unreachable()).status()).isEqualTo(StreamService.DOWN);
        assertThat(StreamService.connectorCheck("c", ConnectorState.notChecked()).status())
                .isEqualTo(StreamService.DEGRADED);
    }

    @Test
    void theWarmupBuildsTheSummaryAndSurvivesAFailure() {
        when(this.meta.runCounts(any())).thenReturn(new MetaRepository.RunCounts(0, 0, 0, 0));
        when(this.meta.lastGoldJob()).thenReturn(List.of());
        when(this.gold.snapshots(anyCollection())).thenReturn(Map.of());
        when(this.meta.exclusions()).thenReturn(Map.of());
        when(this.gold.lastBronzeCommit(any())).thenReturn(Optional.empty());
        when(this.gold.quarantineByStatus()).thenReturn(Map.of());
        TrinoWarmup warmup = new TrinoWarmup(this.platform);
        warmup.warm(new TrinoAvailableEvent());
        verify(this.gold).quarantineByStatus();

        when(this.gold.quarantineByStatus()).thenThrow(new QueryTimeoutException("cold"));
        warmup.warm(new TrinoAvailableEvent());
        verify(this.gold, org.mockito.Mockito.times(2)).quarantineByStatus();
    }

    @Test
    void streamsWhenTrinoIsDownAre503() {
        when(this.connect.state(any())).thenReturn(ConnectorState.unreachable());
        when(this.gold.lastBronzeCommit(any())).thenThrow(new QueryTimeoutException("down"));
        assertThatThrownBy(this.platform::streams).isInstanceOf(UnavailableException.class);
    }

    // ---- runs ----

    static Run run(String id, String kind, String status, String error) {
        return new Run(id, kind, status, "payment", "payments", NOW.minus(Duration.ofHours(1)), NOW, 1, 10L, error);
    }

    @Test
    void runsAreFilteredSortedAndPaged() {
        RunFilter filter = new RunFilter("SILVER", "FAILED", "payment", null, Instant.parse("2026-12-16T00:00:00Z"), null);
        SortOrder sort = SortOrder.parse("finishedAt:asc", MetaRepository.RUN_SORT.keySet(), "startedAt:desc");
        when(this.meta.runs(eq(filter), eq(sort), eq(new Paging(1, 25))))
                .thenReturn(List.of(run("r1", "SILVER", "FAILED", "KeyError: 'amount'")));
        when(this.meta.countRuns(filter)).thenReturn(26L);
        RunView.Page page = this.platform.runs("SILVER", "FAILED", "payment", " ", "2026-12-16T00:00:00Z", null,
                "finishedAt:asc", 1, 25);
        assertThat(page.items().getFirst().errorCode()).isEqualTo("KEY_ERROR");
        assertThat(page.page().totalPages()).isEqualTo(2);
        assertThat(page.appliedSort()).isEqualTo("finishedAt:asc");
        assertThat(page.freshness().asOf()).isEqualTo(LocalDate.parse("2026-12-17"));
    }

    @Test
    void wrongRunFiltersAreBadFilters() {
        assertThatThrownBy(() -> this.platform.runs("GOLD", null, null, null, null, null, null, null, null))
                .isInstanceOfSatisfying(BadFilterException.class, e -> assertThat(e.getField()).isEqualTo("kind"));
        assertThatThrownBy(() -> this.platform.runs(null, null, null, null, null, null, "rows:asc", null, null))
                .isInstanceOfSatisfying(BadFilterException.class, e -> assertThat(e.getField()).isEqualTo("sort"));
        verify(this.meta, never()).runs(any(), any(), any());
    }

    @Test
    void aRunCarriesItsDetailsAndRuleResults() {
        Run run = run("s1", "SILVER", "COMMITTED", null);
        when(this.meta.run("s1")).thenReturn(Optional.of(run));
        when(this.meta.extras(run)).thenReturn(new RunExtras(null, null, null, null, null, 10L, 1L, 0L, false, null,
                null, List.of("b1", "b2")));
        when(this.meta.dqResults("s1")).thenReturn(List.of(new DqRow("s1", "payment", "payments", "PAY-001", "error",
                9, 1, NOW)));
        RunView.Detail detail = this.platform.run("s1");
        assertThat(detail.sourceBatches()).containsExactly("b1", "b2");
        assertThat(detail.errorCode()).isNull();
        assertThat(detail.dq().getFirst().check()).isEqualTo("expr");
        assertThat(detail.dq().getFirst().failureRate()).isEqualTo(0.1);
        when(this.meta.run("nope")).thenReturn(Optional.empty());
        assertThatThrownBy(() -> this.platform.run("nope")).isInstanceOfSatisfying(DataApiException.class,
                e -> assertThat(e.getCode()).isEqualTo("RUN_NOT_FOUND"));
    }

    // ---- quality ----

    @Test
    void qualityShowsRulesQuarantineAndTheGate() {
        when(this.meta.latestDqResults("payments", "warn")).thenReturn(List.of(new DqRow("s1", "payment", "payments",
                "PAY-004", "warn", 0, 0, NOW), new DqRow("s1", "payment", "payments", "PAY-999", "warn", 5, 0, NOW)));
        when(this.gold.quarantineByStatus()).thenReturn(Map.of("OPEN", 7L, "FIXED_AT_SOURCE", 2L));
        when(this.meta.gate()).thenReturn(List.of(new GateRow("payment.payments", 90, 10),
                new GateRow("crm.customers", 99, 1), new GateRow("claims.claims", 0, 0)));
        QualityView quality = this.platform.quality("payments", "warn");
        assertThat(quality.rules()).extracting(QualityView.Rule::check).containsExactly("exists_in", null);
        assertThat(quality.rules().getFirst().failureRate()).isNull();
        assertThat(quality.quarantine().open()).isEqualTo(7);
        assertThat(quality.quarantine().byStatus()).containsExactly(Map.entry("OPEN", 7L),
                Map.entry("FIXED_AT_SOURCE", 2L), Map.entry("ACCEPTED", 0L), Map.entry("IGNORED", 0L));
        assertThat(quality.gate().entities()).containsExactly(new QualityView.GateEntity("payments", 0.1, true));
        assertThat(PlatformService.gateEntity(new GateRow("crm.customers", 99, 1), 0.05))
                .isEqualTo(new QualityView.GateEntity("customers", 0.01, false));
        assertThat(PlatformService.gateEntity(new GateRow("claims.claims", 0, 0), 0.05).errorRate()).isNull();
        assertThatThrownBy(() -> this.platform.quality(null, "fatal")).isInstanceOf(BadFilterException.class);
    }

    // ---- summary ----

    static GoldPublishRow publish(String dataset, String status, String error) {
        return new GoldPublishRow("job1", dataset, LocalDate.parse("2026-12-17"), status, NOW, "1", error,
                "scheduled__2026-12-17");
    }

    @Test
    void theLastGoldPublishSummarisesItsJob() {
        assertThat(PlatformService.goldPublish(List.of()).status()).isEqualTo("NEVER");
        PlatformView.GoldPublish blocked = PlatformService.goldPublish(List.of(publish("a", "PUBLISHED", null),
                publish("b", "BLOCKED", "BLOCKED: payment.payments quarantined 7%")));
        assertThat(blocked.status()).isEqualTo("BLOCKED");
        assertThat(blocked.datasetCount()).isEqualTo(1);
        assertThat(blocked.blockedReason()).isEqualTo("b: payment.payments quarantined 7%");
        assertThat(blocked.runId()).isEqualTo("scheduled__2026-12-17");
        assertThat(PlatformService.goldPublish(List.of(publish("a", "FAILED", "OSError: x"),
                publish("b", "BLOCKED", "BLOCKED: y"))).status()).isEqualTo("FAILED");
        PlatformView.GoldPublish ok = PlatformService.goldPublish(List.of(publish("a", "PUBLISHED", null)));
        assertThat(ok.status()).isEqualTo("PUBLISHED");
        assertThat(ok.publishedAt()).isEqualTo(NOW);
    }

    @Test
    void theSummaryCountsEverything() {
        when(this.meta.runCounts(NOW.minus(Duration.ofHours(24)))).thenReturn(new MetaRepository.RunCounts(5, 3, 1, 1));
        when(this.meta.lastFailure(any())).thenReturn(Optional.of(run("r9", "BRONZE_BATCH", "FAILED", "OSError: x")));
        when(this.meta.lastGoldJob()).thenReturn(List.of(publish("monthly_revenue_v2", "PUBLISHED", null)));
        when(this.gold.snapshots(anyCollection())).thenReturn(Map.of(
                "monthly_revenue_v2", snapshot("monthly_revenue_v2", Duration.ofHours(8))));
        when(this.meta.exclusions()).thenReturn(Map.of());
        when(this.connect.state(any())).thenReturn(new ConnectorState(true, "RUNNING", List.of("RUNNING")));
        this.watcher.poll();
        when(this.gold.lastBronzeCommit(any())).thenReturn(Optional.of(NOW));
        when(this.gold.quarantineByStatus()).thenReturn(Map.of("OPEN", 4L));
        PlatformView.Summary summary = this.platform.summary();
        assertThat(summary.generatedAt()).isEqualTo(NOW);
        assertThat(summary.runsLast24h().failed()).isEqualTo(1);
        assertThat(summary.runsLast24h().lastFailure().errorCode()).isEqualTo("OS_ERROR");
        assertThat(summary.lastGoldPublish().status()).isEqualTo("PUBLISHED");
        assertThat(summary.datasets().total()).isEqualTo(this.catalogue.names().size());
        assertThat(summary.datasets().fresh()).isEqualTo(1);
        assertThat(summary.datasets().neverPublished()).isEqualTo(this.catalogue.names().size() - 1);
        assertThat(summary.streams()).isEqualTo(new PlatformView.Streams(2, 2, 0, 0));
        assertThat(summary.openQuarantine().total()).isEqualTo(4);
        assertThat(summary.freshness().publishedAt()).isEqualTo(NOW.minus(Duration.ofHours(8)));
    }

    @Test
    void aMissingRulesDirectoryStopsTheService() {
        DataApiProperties wrong = new DataApiProperties(Duration.ofHours(48), Duration.ofHours(24), 100, 0.05,
                "does/not/exist", Duration.ofMinutes(15), this.properties.connect(), this.properties.prometheus(), null, null);
        assertThatThrownBy(() -> new RuleCatalogue(wrong)).isInstanceOf(IllegalStateException.class);
    }
}
