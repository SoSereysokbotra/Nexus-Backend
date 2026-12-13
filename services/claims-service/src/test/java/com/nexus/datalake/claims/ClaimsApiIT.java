package com.nexus.datalake.claims;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.Year;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.bson.Document;
import org.bson.types.Decimal128;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;

/**
 * claims-service against a real MongoDB set up like the `sources` profile's claims-db: same
 * image, authentication on, and the same users script (infrastructure/mongo/init/01-users.js),
 * so the service really runs as claims_app (readWrite on claims_db only).
 */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ClaimsApiIT {

    /** Keep in step with infrastructure/compose/sources.yml and infrastructure/VERSIONS.md. */
    private static final DockerImageName MONGO_IMAGE = DockerImageName
            .parse("mongo:8.0@sha256:a41c17abd625b1417858c7c316906cf295f219a8d2fa19340b96be04b3233908");

    private static final Path USERS_SCRIPT = Path.of("..", "..", "infrastructure", "mongo", "init", "01-users.js");

    private static final String SIMULATOR_KEY = "it-simulator-key";

    private static final String EXTRACTOR_KEY = "it-extractor-key";

    @Container
    @SuppressWarnings("resource")
    static final GenericContainer<?> mongo = new GenericContainer<>(MONGO_IMAGE)
            .withCommand("mongod", "--wiredTigerCacheSizeGB", "0.25")
            .withEnv(Map.of("MONGO_INITDB_ROOT_USERNAME", "it-root", "MONGO_INITDB_ROOT_PASSWORD", "it-root-pw",
                    "MONGO_INITDB_DATABASE", "claims_db", "CLAIMS_DB_NAME", "claims_db",
                    "CLAIMS_APP_PASSWORD", "it-app", "CLAIMS_EXTRACT_PASSWORD", "it-extract"))
            .withCopyFileToContainer(MountableFile.forHostPath(USERS_SCRIPT), "/docker-entrypoint-initdb.d/01-users.js")
            .withExposedPorts(27017)
            // The image starts a temporary mongod for init, then the real one: wait for both.
            .waitingFor(Wait.forLogMessage(".*Waiting for connections.*", 2));

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.mongodb.host", mongo::getHost);
        registry.add("spring.mongodb.port", () -> mongo.getMappedPort(27017));
        registry.add("spring.mongodb.password", () -> "it-app");
        registry.add("nexus.security.api-keys.simulator", () -> SIMULATOR_KEY);
        registry.add("nexus.security.api-keys.extractor", () -> EXTRACTOR_KEY);
    }

    @LocalServerPort
    private int port;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private MongoTemplate mongoTemplate;   // authenticated as claims_app, like a legacy-path writer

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
        JsonNode filed = json(file("4200.00"));
        String claimId = filed.get("claimId").asString();
        assertThat(claimId).matches("CLM-" + Year.now(ZoneOffset.UTC).getValue() + "-\\d{6}");
        assertThat(filed.get("status").asString()).isEqualTo("SUBMITTED");
        JsonNode stored = json(this.client.get().uri("/v1/claims/{id}", claimId).retrieve().toEntity(String.class));
        assertThat(stored.get("filedAt").asString()).as("the returned time is the stored time")
                .isEqualTo(filed.get("filedAt").asString());

        assertThat(action(claimId, "approve", "{\"approvedAmount\": 100}").getStatusCode())
                .as("cannot approve before review").isEqualTo(HttpStatus.CONFLICT);
        assertThat(json(action(claimId, "review", "{\"adjusterId\": \"ADJ-17\", \"adjusterName\": \"Sam Lee\"}"))
                .get("adjuster").get("id").asString()).isEqualTo("ADJ-17");
        assertThat(action(claimId, "approve", "{\"approvedAmount\": 4200.01}").getStatusCode())
                .as("CLM-002").isEqualTo(HttpStatus.UNPROCESSABLE_CONTENT);
        assertThat(json(action(claimId, "approve", "{\"approvedAmount\": 3900.00}")).get("approvedAmount")
                .decimalValue()).isEqualByComparingTo("3900.00");
        JsonNode paid = json(action(claimId, "pay", null));
        assertThat(paid.get("status").asString()).isEqualTo("PAID");

        List<String> history = new ArrayList<>();
        paid.get("statusHistory").forEach(entry -> history.add(entry.get("status").asString()));
        assertThat(history).containsExactly("SUBMITTED", "UNDER_REVIEW", "APPROVED", "PAID");
        assertThat(action(claimId, "reject", null).getStatusCode()).as("PAID is final").isEqualTo(HttpStatus.CONFLICT);
    }

    @Test
    void storesTheContractsBsonTypes() {
        String claimId = json(file("4200.00")).get("claimId").asString();
        action(claimId, "review", "{\"adjusterId\": \"ADJ-1\", \"adjusterName\": \"A\"}");
        action(claimId, "approve", "{\"approvedAmount\": 99.95}");

        Document raw = raw(claimId);
        // NumberDecimal, not a double or a string (§4.5); dates as BSON dates; snake_case names.
        assertThat(raw.get("claim_amount")).isEqualTo(Decimal128.parse("4200.00"));
        assertThat(raw.get("approved_amount")).isEqualTo(Decimal128.parse("99.95"));
        assertThat(raw.get("filed_at")).isInstanceOf(Date.class);
        assertThat(raw.get("updated_at")).isInstanceOf(Date.class);
        assertThat(raw.get("incident_date")).isEqualTo("2026-11-28");
        assertThat(raw.getList("status_history", Document.class)).hasSize(3)
                .allSatisfy(entry -> assertThat(entry.get("at")).isInstanceOf(Date.class));
        assertThat(raw).doesNotContainKey("_class");
    }

    @Test
    void transitionsKeepFieldsTheServiceDoesNotKnow() {
        // Schema drift is expected (§4.5): a legacy document with an extra field must keep it.
        this.mongoTemplate.insert(new Document("claim_id", "LEGACY-DRIFT-1").append("customer_id", 1L)
                .append("policy_id", 2L).append("claim_type", "GLASS").append("incident_date", "2025-03-01")
                .append("claim_amount", Decimal128.parse("150.00")).append("status", "SUBMITTED")
                .append("status_history", List.of(new Document("status", "SUBMITTED").append("at", new Date())))
                .append("fraud_score", 0.87).append("updated_at", new Date()), "claims");

        assertThat(action("LEGACY-DRIFT-1", "review", "{\"adjusterId\": \"ADJ-2\", \"adjusterName\": \"B\"}")
                .getStatusCode()).isEqualTo(HttpStatus.OK);

        Document raw = raw("LEGACY-DRIFT-1");
        assertThat(raw.get("fraud_score")).isEqualTo(0.87);
        assertThat(raw.get("status")).isEqualTo("UNDER_REVIEW");
    }

    @Test
    void concurrentDecisionsLetExactlyOneWin() throws Exception {
        String claimId = json(file("500.00")).get("claimId").asString();
        action(claimId, "review", "{\"adjusterId\": \"ADJ-3\", \"adjusterName\": \"C\"}");

        List<Callable<HttpStatusCode>> racers = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            racers.add(i % 2 == 0
                    ? () -> action(claimId, "approve", "{\"approvedAmount\": 100}").getStatusCode()
                    : () -> action(claimId, "reject", null).getStatusCode());
        }
        List<HttpStatusCode> outcomes = new ArrayList<>();
        try (ExecutorService pool = Executors.newFixedThreadPool(racers.size())) {
            for (Future<HttpStatusCode> outcome : pool.invokeAll(racers)) {
                outcomes.add(outcome.get());
            }
        }
        assertThat(outcomes).filteredOn(status -> status.equals(HttpStatus.OK)).hasSize(1);
        assertThat(outcomes).filteredOn(status -> status.equals(HttpStatus.CONFLICT)).hasSize(5);
        assertThat(raw(claimId).getList("status_history", Document.class)).hasSize(3);
    }

    @Test
    void skipsClaimNumbersTakenByTheLegacyPath() {
        String first = json(file("10.00")).get("claimId").asString();
        long next = Long.parseLong(first.substring(first.lastIndexOf('-') + 1)) + 1;
        String taken = first.substring(0, first.lastIndexOf('-') + 1) + "%06d".formatted(next);
        this.mongoTemplate.insert(new Document("claim_id", taken).append("status", "SUBMITTED"), "claims");

        String second = json(file("10.00")).get("claimId").asString();

        assertThat(second).isNotEqualTo(taken);
        assertThat(Long.parseLong(second.substring(second.lastIndexOf('-') + 1))).isEqualTo(next + 1);
    }

    @Test
    void createsIndexesOnStartup() {
        List<String> names = new ArrayList<>();
        this.mongoTemplate.getCollection("claims").listIndexes().forEach(index -> names.add(index.getString("name")));
        assertThat(names).contains("claim_id_unique", "updated_at_claim_id");
    }

    @Test
    void exportsOpenApiSpec() throws IOException {
        byte[] spec = RestClient.create("http://127.0.0.1:" + this.port).get().uri("/v3/api-docs.yaml")
                .retrieve().body(byte[].class);
        assertThat(new String(spec, StandardCharsets.UTF_8))
                .contains("/v1/claims", "/v1/claims/{claimId}/approve", "title: claims-service API");

        Path target = Path.of("target", "openapi", "claims-service-v1.yaml");
        Files.createDirectories(target.getParent());
        Files.write(target, spec);
    }

    @Test
    void extractionPagesByKeysetAndKeepsTheStoredShape() {
        // Far in the future, so the claims other tests write cannot join these pages.
        Instant base = Instant.parse("2030-01-01T00:00:00Z");
        insertPageClaim("IT-PAGE-1", base);
        insertPageClaim("IT-PAGE-2", base);
        insertPageClaim("IT-PAGE-3", base.plusSeconds(1));
        insertPageClaim("IT-PAGE-4", base.plusSeconds(2));
        insertPageClaim("IT-PAGE-5", base.minusSeconds(3600)); // before updatedSince: excluded

        JsonNode first = extractPage("?updatedSince=" + base.minusSeconds(60) + "&limit=2");
        assertThat(claimIds(first)).containsExactly("IT-PAGE-1", "IT-PAGE-2");
        assertThat(first.get("nextCursor").asString()).isNotNull();
        assertThat(first.get("asOf").asString()).isNotBlank();
        // The document is returned as stored: relaxed Extended JSON, not a flattened DTO.
        JsonNode item = first.get("items").get(0);
        assertThat(item.get("_id").get("$oid").asString()).isNotBlank();
        assertThat(item.get("claim_amount").get("$numberDecimal").asString()).isEqualTo("100.00");
        assertThat(item.get("updated_at").get("$date").asString()).isNotBlank();
        assertThat(item.get("status_history").get(0).get("status").asString()).isEqualTo("SUBMITTED");

        JsonNode second = extractPage("?updatedSince=" + base.minusSeconds(60) + "&limit=2&cursor="
                + first.get("nextCursor").asString());
        assertThat(claimIds(second)).containsExactly("IT-PAGE-3", "IT-PAGE-4");
        assertThat(second.get("nextCursor").isNull()).as("the last page has no cursor").isTrue();
    }

    @Test
    void onlyTheExtractorKeyReadsTheCollection() {
        // The collection is the extraction API, so the simulator key cannot read it...
        assertThat(this.client.get().uri("/v1/claims").retrieve().toEntity(String.class).getStatusCode())
                .isEqualTo(HttpStatus.FORBIDDEN);
        // ...and the extractor key cannot use it to write.
        ResponseEntity<String> write = RestClient.builder().baseUrl("http://127.0.0.1:" + this.port)
                .defaultStatusHandler(status -> true, (request, response) -> { })
                .build()
                .post().uri("/v1/claims").contentType(MediaType.APPLICATION_JSON)
                .header(HttpHeaders.AUTHORIZATION, "ApiKey " + EXTRACTOR_KEY)
                .body("{}").retrieve().toEntity(String.class);
        assertThat(write.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    }

    private void insertPageClaim(String claimId, Instant updatedAt) {
        this.mongoTemplate.insert(new Document("claim_id", claimId).append("customer_id", 1L)
                .append("policy_id", 2L).append("claim_type", "GLASS").append("incident_date", "2029-12-30")
                .append("filed_at", Date.from(updatedAt)).append("claim_amount", Decimal128.parse("100.00"))
                .append("status", "SUBMITTED")
                .append("status_history", List.of(new Document("status", "SUBMITTED").append("at", Date.from(updatedAt))))
                .append("updated_at", Date.from(updatedAt)), "claims");
    }

    private JsonNode extractPage(String query) {
        return json(RestClient.create("http://127.0.0.1:" + this.port).get().uri("/v1/claims" + query)
                .header(HttpHeaders.AUTHORIZATION, "ApiKey " + EXTRACTOR_KEY)
                .retrieve().toEntity(String.class));
    }

    private static List<String> claimIds(JsonNode page) {
        List<String> ids = new ArrayList<>();
        page.get("items").forEach(item -> ids.add(item.get("claim_id").asString()));
        return ids;
    }

    private ResponseEntity<String> file(String amount) {
        return this.client.post().uri("/v1/claims").contentType(MediaType.APPLICATION_JSON).body("""
                {"customerId": 501, "policyId": 9012, "claimType": "COLLISION", "incidentDate": "2026-11-28",
                 "claimAmount": %s}""".formatted(amount))
                .retrieve().toEntity(String.class);
    }

    private ResponseEntity<String> action(String claimId, String verb, String body) {
        RestClient.RequestBodySpec request = this.client.post().uri("/v1/claims/{id}/{verb}", claimId, verb)
                .contentType(MediaType.APPLICATION_JSON);
        if (body != null) {
            request.body(body);
        }
        return request.retrieve().toEntity(String.class);
    }

    private Document raw(String claimId) {
        return this.mongoTemplate.findOne(query(where("claim_id").is(claimId)), Document.class, "claims");
    }

    private JsonNode json(ResponseEntity<String> response) {
        return this.objectMapper.readTree(response.getBody());
    }
}
