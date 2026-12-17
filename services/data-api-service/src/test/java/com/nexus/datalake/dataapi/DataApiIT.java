package com.nexus.datalake.dataapi;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import com.nexus.datalake.dataapi.domain.Paging;
import com.nexus.datalake.dataapi.domain.SortOrder;
import com.nexus.datalake.dataapi.repository.MetaRepository;
import com.nexus.datalake.dataapi.repository.MetaRepository.GateRow;
import com.nexus.datalake.dataapi.repository.MetaRepository.Run;
import com.nexus.datalake.dataapi.repository.MetaRepository.RunFilter;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The service against a real {@code platform_meta}, set up as the compose stack sets it up: the
 * roles script, the migrations run as {@code platform_owner}, and the service connected as the
 * read-only {@code platform_extract}. Trino is unreachable on purpose: the run history must
 * still be served, and a Gold answer with nothing cached must be a {@code 503}.
 */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class DataApiIT {

    /** Keep in step with infrastructure/compose/sources.yml and infrastructure/VERSIONS.md. */
    private static final DockerImageName POSTGRES_IMAGE = DockerImageName
            .parse("postgres:17-alpine@sha256:69bacad2d537e24ac7f3e54cf875c3f0c2e8a985a40db3f63d27ab777748cd67")
            .asCompatibleSubstituteFor("postgres");

    private static final Path REPO = Path.of("..", "..");

    private static final String ANALYST_KEY = "it-analyst-key";

    @Container
    static final PostgreSQLContainer postgres = new PostgreSQLContainer(POSTGRES_IMAGE)
            .withDatabaseName("platform_meta")
            .withUsername("postgres")
            .withPassword("it-superuser")
            .withEnv(Map.of("EDL_ROLE_PREFIX", "platform", "EDL_OWNER_PASSWORD", "it-owner",
                    "EDL_APP_PASSWORD", "it-app", "EDL_EXTRACT_PASSWORD", "it-extract"))
            .withCopyFileToContainer(MountableFile.forHostPath(
                    REPO.resolve("infrastructure/postgres/init/01-roles.sh"), 0755),
                    "/docker-entrypoint-initdb.d/01-roles.sh");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("nexus.data-api.meta.url", postgres::getJdbcUrl);
        registry.add("nexus.data-api.meta.username", () -> "platform_extract");
        registry.add("nexus.data-api.meta.password", () -> "it-extract");
        registry.add("nexus.data-api.trino.url", () -> "jdbc:trino://127.0.0.1:9/lake");
        registry.add("nexus.data-api.connect.url", () -> "http://127.0.0.1:9");
        registry.add("nexus.data-api.rules-directory", () -> REPO.resolve("data-quality/rules").toString());
        registry.add("nexus.security.api-keys.analyst", () -> ANALYST_KEY);
    }

    @BeforeAll
    static void migrateAndSeed() throws Exception {
        try (Connection connection = DriverManager.getConnection(postgres.getJdbcUrl(), "platform_owner", "it-owner");
                Statement statement = connection.createStatement();
                Stream<Path> files = Files.list(REPO.resolve("ingestion/metadata/sql"))) {
            for (Path file : files.filter(path -> path.toString().endsWith(".sql")).sorted().toList()) {
                statement.execute(Files.readString(file));
            }
            statement.execute("""
                    INSERT INTO batch_runs (batch_id, source_system, source_entity, window_start, window_end, status,
                                            started_at, finished_at, row_count, bytes, files, attempt, error,
                                            contract_version, pipeline_run_id)
                    VALUES ('b-ok', 'crm', 'customers', now() - interval '2 hours', now() - interval '1 hour',
                            'COMMITTED', now() - interval '50 minutes', now() - interval '49 minutes', 120, 4096,
                            '["bronze/crm/customers/a.parquet", "bronze/crm/customers/b.parquet"]', 1, NULL, 1,
                            'scheduled__1'),
                           ('b-bad', 'payment', 'payments', now() - interval '3 hours', now() - interval '2 hours',
                            'FAILED', now() - interval '30 minutes', now() - interval '29 minutes', NULL, NULL, NULL, 2,
                            'ConnectionError: payment_db refused the connection', 1, NULL),
                           ('b-old', 'crm', 'customers', now() - interval '3 days', now() - interval '2 days',
                            'COMMITTED', now() - interval '2 days', now() - interval '2 days', 5, 10, '[]', 1, NULL, 1,
                            NULL);
                    INSERT INTO silver_runs (run_id, entity, status, full_rebuild, started_at, finished_at,
                                             source_batches, rows_upserted, rows_quarantined, rows_dropped)
                    VALUES ('s-crm', 'crm.customers', 'COMMITTED', false, now() - interval '40 minutes',
                            now() - interval '39 minutes', '["b-ok"]', 95, 5, 0),
                           ('stream_1', 'payment.payments', 'COMMITTED', false, now() - interval '20 hours',
                            now() - interval '20 hours', NULL, 10, 1, 0),
                           ('stream_2', 'payment.payments', 'COMMITTED', false, now() - interval '10 minutes',
                            now() - interval '10 minutes', NULL, 30, 0, 0),
                           ('stream_0', 'payment.payments', 'COMMITTED', false, now() - interval '30 hours',
                            now() - interval '30 hours', NULL, 1000, 1000, 0);
                    INSERT INTO dq_results (run_id, source_system, source_entity, rule_id, severity, passed_count,
                                            failed_count)
                    VALUES ('s-crm', 'crm', 'customers', 'CUS-002', 'error', 95, 5),
                           ('s-crm', 'crm', 'customers', 'CUS-005', 'warn', 100, 0);
                    INSERT INTO gold_publishes (publish_id, job_id, dataset, as_of_date, status, started_at,
                                                finished_at, snapshot_id, row_count, excluded, pipeline_run_id)
                    VALUES ('p1', 'job-old', 'claims_analytics', current_date - 1, 'PUBLISHED', now() - interval '1 day',
                            now() - interval '1 day', 11, 10, '{"orphan_claims": 9}', NULL),
                           ('p2', 'job-new', 'claims_analytics', current_date, 'PUBLISHED', now() - interval '2 hours',
                            now() - interval '2 hours', 12, 10, '{"orphan_claims": 3}', 'manual__2'),
                           ('p3', 'job-new', 'monthly_revenue_v2', current_date, 'PUBLISHED', now() - interval '2 hours',
                            now() - interval '2 hours', 13, 10, '{"excluded_payments": 0}', 'manual__2');
                    INSERT INTO gold_publishes (publish_id, job_id, dataset, as_of_date, status, started_at,
                                                finished_at, error, pipeline_run_id)
                    VALUES ('p4', 'job-new', 'customer_360', current_date, 'BLOCKED', now() - interval '2 hours',
                            now() - interval '1 hour', 'BLOCKED: crm.customers quarantined 6%', 'manual__2');
                    """);
        }
    }

    @LocalServerPort
    private int port;

    @Autowired
    private MetaRepository meta;

    @Autowired
    private ObjectMapper objectMapper;

    private RestClient client;

    @BeforeEach
    void setUp() {
        this.client = RestClient.builder()
                .baseUrl("http://127.0.0.1:" + this.port)
                .defaultHeader("X-API-Key", ANALYST_KEY)
                .defaultStatusHandler(status -> true, (request, response) -> { })
                .build();
    }

    private ResponseEntity<JsonNode> get(String path) {
        ResponseEntity<String> response = this.client.get().uri(path).retrieve().toEntity(String.class);
        return ResponseEntity.status(response.getStatusCode()).headers(response.getHeaders())
                .body(this.objectMapper.readTree(response.getBody()));
    }

    // ---- the repository's SQL ----

    @Test
    void runsFromBothTablesAreFilteredSortedAndCounted() {
        SortOrder newest = SortOrder.parse(null, MetaRepository.RUN_SORT.keySet(), "startedAt:desc");
        RunFilter all = new RunFilter(null, null, null, null, null, null);
        assertThat(this.meta.countRuns(all)).isEqualTo(7);
        assertThat(this.meta.runs(all, newest, new Paging(1, 3))).extracting(Run::runId)
                .containsExactly("stream_2", "b-bad", "s-crm");
        RunFilter silverCrm = new RunFilter("SILVER", "COMMITTED", "crm", "customers", null, null);
        Run silver = this.meta.runs(silverCrm, newest, new Paging(1, 10)).getFirst();
        assertThat(silver.rowCount()).isEqualTo(95);
        assertThat(silver.attempt()).isEqualTo(1);
        RunFilter lastDay = new RunFilter("BRONZE_BATCH", null, null, null,
                Instant.now().minusSeconds(24 * 3600), null);
        assertThat(this.meta.countRuns(lastDay)).isEqualTo(2);
        SortOrder byFinish = SortOrder.parse("finishedAt:asc", MetaRepository.RUN_SORT.keySet(), "startedAt:desc");
        assertThat(this.meta.runs(all, byFinish, new Paging(1, 2))).extracting(Run::runId)
                .containsExactly("b-old", "stream_0");
    }

    @Test
    void runCountsAndTheLastFailureCoverTheLastDay() {
        Instant since = Instant.now().minusSeconds(24 * 3600);
        assertThat(this.meta.runCounts(since)).isEqualTo(new MetaRepository.RunCounts(5, 4, 1, 0));
        assertThat(this.meta.lastFailure(since).orElseThrow().error()).startsWith("ConnectionError");
    }

    @Test
    void theGateSumsAStreamsRunsOverItsLastDay() {
        assertThat(this.meta.gate()).containsExactly(new GateRow("crm.customers", 95, 5),
                new GateRow("payment.payments", 40, 1));
    }

    @Test
    void goldPublishesGiveTheLastJobAndEachDatasetsExclusions() {
        assertThat(this.meta.lastGoldJob()).extracting(MetaRepository.GoldPublishRow::dataset)
                .containsExactly("claims_analytics", "customer_360", "monthly_revenue_v2");
        assertThat(this.meta.exclusions()).containsEntry("claims_analytics", Map.of("orphan_claims", 3L))
                .doesNotContainKey("customer_360");
        assertThat(this.meta.lastPublishedAt()).isPresent();
    }

    // ---- the API, end to end ----

    @Test
    void aRunIsServedWithItsRuleResultsWhileTrinoIsDown() {
        ResponseEntity<JsonNode> response = get("/v1/platform/runs/s-crm");
        assertThat(response.getStatusCode().value()).isEqualTo(200);
        JsonNode run = response.getBody();
        assertThat(run.get("kind").asString()).isEqualTo("SILVER");
        assertThat(run.get("sourceBatches").get(0).asString()).isEqualTo("b-ok");
        assertThat(run.get("dq").get(0).get("check").asString()).isEqualTo("regex");
        assertThat(run.get("dq").get(0).get("failureRate").asDouble()).isEqualTo(0.05);
        assertThat(run.get("freshness").get("stale").asBoolean()).isFalse();

        JsonNode batch = get("/v1/platform/runs/b-ok").getBody();
        assertThat(batch.get("files").asInt()).isEqualTo(2);
        assertThat(batch.get("pipelineRunId").asString()).isEqualTo("scheduled__1");

        JsonNode failed = get("/v1/platform/runs?status=FAILED").getBody();
        assertThat(failed.get("items").get(0).get("errorCode").asString()).isEqualTo("CONNECTION_ERROR");
        assertThat(failed.get("page").get("totalItems").asInt()).isEqualTo(1);
        assertThat(failed.get("appliedSort").asString()).isEqualTo("startedAt:desc");
    }

    @Test
    void aGoldAnswerWithNothingCachedIs503WhileTrinoIsDown() {
        ResponseEntity<JsonNode> response = get("/v1/revenue/monthly");
        assertThat(response.getStatusCode().value()).isEqualTo(503);
        assertThat(response.getHeaders().getContentType()).isEqualTo(MediaType.APPLICATION_PROBLEM_JSON);
        assertThat(response.getBody().get("code").asString()).isEqualTo("UPSTREAM_UNAVAILABLE");
        assertThat(response.getBody().get("detail").asString()).doesNotContain("Exception");
    }

    @Test
    void unknownRunsAndBadFiltersAreProblems() {
        assertThat(get("/v1/platform/runs/nope").getBody().get("code").asString()).isEqualTo("RUN_NOT_FOUND");
        JsonNode bad = get("/v1/platform/runs?pageSize=500").getBody();
        assertThat(bad.get("status").asInt()).isEqualTo(400);
        assertThat(bad.get("field").asString()).isEqualTo("pageSize");
    }

    @Test
    void theHealthProbeIsUpWithoutTrino() {
        ResponseEntity<String> health = RestClient.create("http://127.0.0.1:" + this.port).get()
                .uri("/actuator/health/readiness").retrieve().toEntity(String.class);
        assertThat(health.getStatusCode().value()).isEqualTo(200);
        assertThat(List.of(health.getBody())).allMatch(body -> body.contains("UP"));
    }
}
