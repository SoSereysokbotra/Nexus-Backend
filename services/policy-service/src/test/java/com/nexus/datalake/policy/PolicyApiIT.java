package com.nexus.datalake.policy;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.Year;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import com.nexus.datalake.policy.domain.BillingFrequency;
import com.nexus.datalake.policy.domain.PolicyType;
import com.nexus.datalake.policy.service.NewPolicy;
import com.nexus.datalake.policy.service.PolicyService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.RestClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * policy-service against a real PostgreSQL set up like the `sources` compose profile (same
 * image, same roles script), so Flyway runs as policy_owner and the service as policy_app.
 */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PolicyApiIT {

    /** Keep in step with infrastructure/compose/sources.yml and infrastructure/VERSIONS.md. */
    private static final DockerImageName POSTGRES_IMAGE = DockerImageName
            .parse("postgres:17-alpine@sha256:69bacad2d537e24ac7f3e54cf875c3f0c2e8a985a40db3f63d27ab777748cd67")
            .asCompatibleSubstituteFor("postgres");

    private static final Path ROLES_SCRIPT = Path.of("..", "..", "infrastructure", "postgres", "init", "01-roles.sh");

    private static final String SIMULATOR_KEY = "it-simulator-key";

    @Container
    static final PostgreSQLContainer postgres = new PostgreSQLContainer(POSTGRES_IMAGE)
            .withDatabaseName("policy_db")
            .withUsername("postgres")
            .withPassword("it-superuser")
            .withEnv(Map.of("EDL_ROLE_PREFIX", "policy", "EDL_OWNER_PASSWORD", "it-owner",
                    "EDL_APP_PASSWORD", "it-app", "EDL_EXTRACT_PASSWORD", "it-extract"))
            .withCopyFileToContainer(MountableFile.forHostPath(ROLES_SCRIPT, 0755),
                    "/docker-entrypoint-initdb.d/01-roles.sh");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", () -> "policy_app");
        registry.add("spring.datasource.password", () -> "it-app");
        registry.add("spring.flyway.user", () -> "policy_owner");
        registry.add("spring.flyway.password", () -> "it-owner");
        registry.add("nexus.security.api-keys.simulator", () -> SIMULATOR_KEY);
    }

    @LocalServerPort
    private int port;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JdbcTemplate jdbc;    // connected as policy_app, like a legacy-path writer with DML rights

    @Autowired
    private PolicyService policyService;

    @Autowired
    private PlatformTransactionManager transactionManager;

    private RestClient client;

    @BeforeEach
    void setUp() {
        this.client = RestClient.builder()
                .baseUrl("http://127.0.0.1:" + this.port)
                .defaultHeader(HttpHeaders.AUTHORIZATION, "ApiKey " + SIMULATOR_KEY)
                .defaultStatusHandler(status -> true, (request, response) -> { })
                .build();
    }

    @Test
    void lifecycleThroughTheApi() {
        JsonNode created = json(create("2027-01-01", "2027-12-31"));
        long id = created.get("policyId").asLong();
        assertThat(created.get("status").asString()).isEqualTo("PENDING");
        // Assigned by the database trigger: POL-<year of creation>-<id, 6 digits>.
        assertThat(created.get("policyNumber").asString())
                .isEqualTo("POL-%d-%06d".formatted(Year.now(ZoneOffset.UTC).getValue(), id));
        assertThat(created.get("premiumAmount").decimalValue()).isEqualByComparingTo("120.50");

        assertThat(action(id, "lapse").getStatusCode()).as("PENDING cannot lapse").isEqualTo(HttpStatus.CONFLICT);
        assertThat(json(action(id, "activate")).get("status").asString()).isEqualTo("ACTIVE");
        assertThat(action(id, "expire").getStatusCode()).as("end date still ahead").isEqualTo(HttpStatus.CONFLICT);
        assertThat(json(action(id, "lapse")).get("status").asString()).isEqualTo("LAPSED");
        assertThat(action(id, "activate").getStatusCode()).as("LAPSED is final").isEqualTo(HttpStatus.CONFLICT);

        JsonNode stored = json(this.client.get().uri("/v1/policies/{id}", id).retrieve().toEntity(String.class));
        assertThat(stored.get("status").asString()).isEqualTo("LAPSED");
        assertThat(stored.get("updatedAt").asString()).isNotEqualTo(stored.get("createdAt").asString());

        List<Map<String, Object>> events = this.jdbc.queryForList(
                "SELECT aggregate_type, event_type, event_version, payload::text AS payload "
                        + "FROM outbox WHERE aggregate_id = ? ORDER BY occurred_at, id",
                String.valueOf(id));
        assertThat(events).extracting(row -> row.get("event_type"))
                .containsExactly("PolicyCreated", "PolicyActivated", "PolicyLapsed");
        for (Map<String, Object> row : events) {
            assertThat(row.get("aggregate_type")).isEqualTo("Policy");
            assertThat(row.get("event_version")).isEqualTo(1);
            JsonNode payload = this.objectMapper.readTree(row.get("payload").toString());
            assertThat(payload.get("policyId").asLong()).isEqualTo(id);
        }
    }

    @Test
    void rolledBackTransactionProducesNoPolicyAndNoOutboxEvent() {
        long customerMarker = 998877L;
        new TransactionTemplate(this.transactionManager).executeWithoutResult(status -> {
            this.policyService.create(new NewPolicy(customerMarker, PolicyType.AUTO, new java.math.BigDecimal("88.00"),
                    BillingFrequency.ANNUAL, LocalDate.of(2027, 1, 1), LocalDate.of(2027, 12, 31)));
            status.setRollbackOnly();
        });

        Integer policiesCount = this.jdbc.queryForObject(
                "SELECT COUNT(*) FROM policies WHERE customer_id = ?", Integer.class, customerMarker);
        Integer outboxCount = this.jdbc.queryForObject(
                "SELECT COUNT(*) FROM outbox WHERE (payload->>'customerId')::bigint = ?", Integer.class,
                customerMarker);
        assertThat(policiesCount).isZero();
        assertThat(outboxCount).isZero();
    }

    @Test
    void createValidatesDatesAndPremium() {
        ResponseEntity<String> response = create("2027-01-01", "2026-12-31");
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(json(response).get("errors").has("endDateOnOrAfterStartDate")).isTrue();
    }

    @Test
    void activePolicyPastItsEndDateCanExpire() {
        long id = legacyInsert("ACTIVE", LocalDate.of(2020, 1, 1), LocalDate.of(2020, 12, 31), null);

        assertThat(json(action(id, "expire")).get("status").asString()).isEqualTo("EXPIRED");
    }

    @Test
    void legacyRowsWithDefectsStayReadableAndKeepTheirNumber() {
        // The legacy path (§4.6.8) can store values the API would refuse (POL-002, POL-003).
        long id = legacyInsert("SUSPENDED", LocalDate.of(2027, 6, 1), LocalDate.of(2027, 1, 1), "LEGACY-0001");

        JsonNode stored = json(this.client.get().uri("/v1/policies/{id}", id).retrieve().toEntity(String.class));
        assertThat(stored.get("status").asString()).isEqualTo("SUSPENDED");
        assertThat(stored.get("policyNumber").asString()).isEqualTo("LEGACY-0001");

        ResponseEntity<String> lapse = action(id, "lapse");
        assertThat(lapse.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(json(lapse).get("detail").asString()).contains("unrecognised status 'SUSPENDED'");
    }

    @Test
    void policyNumberIsUnique() {
        legacyInsert("ACTIVE", LocalDate.of(2027, 1, 1), LocalDate.of(2027, 12, 31), "DUP-0001");

        assertThatThrownBy(() -> legacyInsert("ACTIVE", LocalDate.of(2027, 1, 1), LocalDate.of(2027, 12, 31),
                "DUP-0001")).isInstanceOf(DuplicateKeyException.class);
    }

    @Test
    void concurrentTransitionsOnOnePolicyLetExactlyOneWin() throws Exception {
        long id = json(create("2027-01-01", "2027-12-31")).get("policyId").asLong();
        action(id, "activate");

        // lapse and cancel race: the row lock serialises them, the loser sees a final status.
        List<Callable<HttpStatusCode>> racers = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            String verb = (i % 2 == 0) ? "lapse" : "cancel";
            racers.add(() -> action(id, verb).getStatusCode());
        }
        List<HttpStatusCode> outcomes = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(racers.size())) {
            for (Future<HttpStatusCode> outcome : pool.invokeAll(racers)) {
                outcomes.add(outcome.get());
            }
        }
        assertThat(outcomes).filteredOn(status -> status.equals(HttpStatus.OK)).hasSize(1);
        assertThat(outcomes).filteredOn(status -> status.equals(HttpStatus.CONFLICT)).hasSize(racers.size() - 1);
    }

    @Test
    void exportsOpenApiSpec() throws IOException {
        byte[] spec = RestClient.create("http://127.0.0.1:" + this.port).get().uri("/v3/api-docs.yaml")
                .retrieve().body(byte[].class);
        assertThat(new String(spec, java.nio.charset.StandardCharsets.UTF_8))
                .contains("/v1/policies", "/v1/policies/{policyId}/activate", "/v1/policies/{policyId}/expire",
                        "title: policy-service API");

        Path target = Path.of("target", "openapi", "policy-service-v1.yaml");
        Files.createDirectories(target.getParent());
        Files.write(target, spec);
    }

    private ResponseEntity<String> create(String startDate, String endDate) {
        return this.client.post().uri("/v1/policies").contentType(MediaType.APPLICATION_JSON).body("""
                {"customerId": 42, "policyType": "HOME", "premiumAmount": 120.50, "billingFrequency": "MONTHLY",
                 "startDate": "%s", "endDate": "%s"}""".formatted(startDate, endDate))
                .retrieve().toEntity(String.class);
    }

    private ResponseEntity<String> action(long id, String verb) {
        return this.client.post().uri("/v1/policies/{id}/{verb}", id, verb).retrieve().toEntity(String.class);
    }

    private long legacyInsert(String status, LocalDate start, LocalDate end, String policyNumber) {
        return this.jdbc.queryForObject("""
                INSERT INTO policies (policy_number, customer_id, policy_type, premium_amount, billing_frequency,
                                      start_date, end_date, status)
                VALUES (?, 99, 'AUTO', 75.00, 'ANNUAL', ?, ?, ?)
                RETURNING policy_id""", Long.class, policyNumber, start, end, status);
    }

    private JsonNode json(ResponseEntity<String> response) {
        return this.objectMapper.readTree(response.getBody());
    }
}
