package com.nexus.datalake.customer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import com.nexus.datalake.customer.api.CustomerEmailFormat;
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
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.web.client.RestClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * customer-service end to end against a real PostgreSQL, set up exactly like the
 * `sources` compose profile: same image, and the same roles script
 * (infrastructure/postgres/init/01-roles.sh). So Flyway really runs as crm_owner, the
 * service really runs as crm_app, and the default privileges are exercised.
 */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class CustomerApiIT {

    /** Keep in step with infrastructure/compose/sources.yml and infrastructure/VERSIONS.md. */
    private static final DockerImageName POSTGRES_IMAGE = DockerImageName
            .parse("postgres:17-alpine@sha256:69bacad2d537e24ac7f3e54cf875c3f0c2e8a985a40db3f63d27ab777748cd67")
            .asCompatibleSubstituteFor("postgres");

    private static final Path ROLES_SCRIPT = Path.of("..", "..", "infrastructure", "postgres", "init", "01-roles.sh");

    private static final String SIMULATOR_KEY = "it-simulator-key";

    @Container
    static final PostgreSQLContainer postgres = new PostgreSQLContainer(POSTGRES_IMAGE)
            .withDatabaseName("crm_db")
            .withUsername("postgres")
            .withPassword("it-superuser")
            .withEnv(Map.of("EDL_ROLE_PREFIX", "crm", "EDL_OWNER_PASSWORD", "it-owner",
                    "EDL_APP_PASSWORD", "it-app", "EDL_EXTRACT_PASSWORD", "it-extract"))
            .withCopyFileToContainer(MountableFile.forHostPath(ROLES_SCRIPT, 0755),
                    "/docker-entrypoint-initdb.d/01-roles.sh");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", () -> "crm_app");
        registry.add("spring.datasource.password", () -> "it-app");
        registry.add("spring.flyway.user", () -> "crm_owner");
        registry.add("spring.flyway.password", () -> "it-owner");
        registry.add("nexus.security.api-keys.simulator", () -> SIMULATOR_KEY);
    }

    @LocalServerPort
    private int port;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JdbcTemplate jdbc;    // connected as crm_app, like a legacy-path writer with DML rights

    private RestClient client;

    @BeforeEach
    void setUp() {
        this.client = RestClient.builder()
                .baseUrl("http://127.0.0.1:" + this.port)
                .defaultHeader(HttpHeaders.AUTHORIZATION, "ApiKey " + SIMULATOR_KEY)
                .defaultStatusHandler(status -> true, (request, response) -> { })   // assert statuses ourselves
                .build();
    }

    @Test
    void customerLifecycleThroughTheApi() {
        ResponseEntity<String> created = post("""
                {"firstName": "Ada", "lastName": "Lovelace", "email": " ADA@Example.com ",
                 "countryCode": "GB", "registrationDate": "2026-12-01"}""");
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        JsonNode body = json(created);
        long id = body.get("customerId").asLong();
        Instant createdAt = Instant.parse(body.get("createdAt").asString());
        Instant firstUpdatedAt = Instant.parse(body.get("updatedAt").asString());
        assertThat(created.getHeaders().getLocation()).hasToString("http://127.0.0.1:" + this.port + "/v1/customers/" + id);
        assertThat(created.getHeaders().getFirst("Deprecation")).isEqualTo("@1797811200");
        assertThat(created.getHeaders().getFirst("Sunset")).isEqualTo("Wed, 30 Jun 2027 00:00:00 GMT");
        assertThat(created.getHeaders().getFirst(HttpHeaders.LINK))
                .isEqualTo("</v2/customers>; rel=\"successor-version\"");
        // v1 stores the email exactly as given: not trimmed, not lower-cased (§4.2).
        assertThat(body.get("email").asString()).isEqualTo(" ADA@Example.com ");
        assertThat(firstUpdatedAt).isEqualTo(createdAt);

        ResponseEntity<String> patched = this.client.patch().uri("/v1/customers/{id}", id)
                .contentType(MediaType.APPLICATION_JSON).body("""
                        {"city": "London"}""").retrieve().toEntity(String.class);
        assertThat(patched.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode patchedBody = json(patched);
        assertThat(patchedBody.get("city").asString()).isEqualTo("London");
        assertThat(patchedBody.get("firstName").asString()).isEqualTo("Ada");
        // updated_at comes from the database trigger, read back after the update.
        assertThat(Instant.parse(patchedBody.get("updatedAt").asString())).isAfter(firstUpdatedAt);
        assertThat(Instant.parse(patchedBody.get("createdAt").asString())).isEqualTo(createdAt);

        assertThat(this.client.delete().uri("/v1/customers/{id}", id).retrieve().toBodilessEntity().getStatusCode())
                .isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(get(id).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(this.client.delete().uri("/v1/customers/{id}", id).retrieve().toBodilessEntity().getStatusCode())
                .as("delete is idempotent").isEqualTo(HttpStatus.NO_CONTENT);

        // Soft delete: the row stays, with deleted_at set, and updated_at moved again so
        // incremental extraction picks the deletion up (ADR-011, §5.1).
        Map<String, Object> row = this.jdbc.queryForMap(
                "SELECT deleted_at, updated_at > ? AS moved FROM customers WHERE customer_id = ?",
                java.sql.Timestamp.from(firstUpdatedAt), id);
        assertThat(row.get("deleted_at")).isNotNull();
        assertThat(row.get("moved")).isEqualTo(true);
    }

    @Test
    void customerLifecycleThroughV2() {
        ResponseEntity<String> created = v2Post("""
                {"firstName": "Grace", "lastName": "Hopper", "email": "Grace.Hopper@Example.COM",
                 "countryCode": "US", "registrationDate": "2026-12-01"}""");
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        JsonNode body = json(created);
        long id = body.get("customerId").asLong();
        assertThat(created.getHeaders().getLocation())
                .hasToString("http://127.0.0.1:" + this.port + "/v2/customers/" + id);
        // v2 accepts upper case and stores it as sent; Silver lower-cases it (§4.2, §11).
        assertThat(body.get("email").asString()).isEqualTo("Grace.Hopper@Example.COM");
        assertThat(created.getHeaders().getFirst("Deprecation")).isNull();
        assertThat(created.getHeaders().getFirst("Sunset")).isNull();
        assertThat(created.getHeaders().getFirst(HttpHeaders.LINK)).isNull();

        ResponseEntity<String> patched = this.client.patch().uri("/v2/customers/{id}", id)
                .contentType(MediaType.APPLICATION_JSON).body("""
                        {"city": "Arlington"}""").retrieve().toEntity(String.class);
        assertThat(patched.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(json(patched).get("city").asString()).isEqualTo("Arlington");

        assertThat(this.client.delete().uri("/v2/customers/{id}", id).retrieve().toBodilessEntity().getStatusCode())
                .isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(this.client.get().uri("/v2/customers/{id}", id).retrieve().toEntity(String.class).getStatusCode())
                .isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void v2RejectsABadEmailAndStoresNoRow() {
        String email = "not-an-email";
        long before = this.jdbc.queryForObject("SELECT count(*) FROM customers", Long.class);
        ResponseEntity<String> response = v2Post("""
                {"firstName": "Bad", "lastName": "Email", "email": "%s",
                 "registrationDate": "2026-12-01"}""".formatted(email));
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getHeaders().getContentType()).isEqualTo(MediaType.APPLICATION_PROBLEM_JSON);
        assertThat(response.getBody()).doesNotContain(email).contains("must be a valid email address");
        assertThat(this.jdbc.queryForObject("SELECT count(*) FROM customers", Long.class)).isEqualTo(before);

        ResponseEntity<String> created = v2Post("""
                {"firstName": "Ada", "lastName": "Lovelace", "email": "ada@example.com",
                 "registrationDate": "2026-12-01"}""");
        long id = json(created).get("customerId").asLong();
        ResponseEntity<String> badPatch = this.client.patch().uri("/v2/customers/{id}", id)
                .contentType(MediaType.APPLICATION_JSON).body("""
                        {"email": "still bad"}""").retrieve().toEntity(String.class);
        assertThat(badPatch.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(badPatch.getBody()).doesNotContain("still bad");
        assertThat(this.jdbc.queryForObject("SELECT email FROM customers WHERE customer_id = ?", String.class, id))
                .isEqualTo("ada@example.com");
    }

    @Test
    void v2CanReadPatchAndDeleteARowWithABadEmailFromTheLegacyPath() {
        Long id = this.jdbc.queryForObject("""
                INSERT INTO customers (first_name, last_name, email, registration_date)
                VALUES ('Legacy', 'BadEmail', 'legacy-bad-email', DATE '2026-12-01')
                RETURNING customer_id""", Long.class);

        ResponseEntity<String> read = this.client.get().uri("/v2/customers/{id}", id).retrieve().toEntity(String.class);
        assertThat(read.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(json(read).get("email").asString()).isEqualTo("legacy-bad-email");

        ResponseEntity<String> patched = this.client.patch().uri("/v2/customers/{id}", id)
                .contentType(MediaType.APPLICATION_JSON).body("""
                        {"city": "York"}""").retrieve().toEntity(String.class);
        assertThat(patched.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(json(patched).get("city").asString()).isEqualTo("York");
        assertThat(json(patched).get("email").asString()).isEqualTo("legacy-bad-email");

        assertThat(this.client.delete().uri("/v2/customers/{id}", id).retrieve().toBodilessEntity().getStatusCode())
                .isEqualTo(HttpStatus.NO_CONTENT);
    }

    @Test
    void triggerMaintainsUpdatedAtForLegacyPathWrites() {
        // The legacy import path (§4.6.8) writes SQL directly; the trigger must still move
        // the watermark column, and an INSERT may carry historical timestamps.
        Long id = this.jdbc.queryForObject("""
                INSERT INTO customers (first_name, last_name, registration_date, created_at, updated_at)
                VALUES ('Old', 'Import', DATE '2019-03-01', TIMESTAMPTZ '2019-03-01 09:00Z', TIMESTAMPTZ '2019-03-01 09:00Z')
                RETURNING customer_id""", Long.class);
        assertThat(this.jdbc.queryForObject("SELECT updated_at FROM customers WHERE customer_id = ?",
                java.sql.Timestamp.class, id).toInstant()).isEqualTo(Instant.parse("2019-03-01T09:00:00Z"));

        this.jdbc.update("UPDATE customers SET city = 'Leeds' WHERE customer_id = ?", id);

        Instant updatedAt = this.jdbc.queryForObject("SELECT updated_at FROM customers WHERE customer_id = ?",
                java.sql.Timestamp.class, id).toInstant();
        assertThat(updatedAt).isAfter(Instant.parse("2026-01-01T00:00:00Z"));
    }

    @Test
    void serviceRoleCannotChangeTheSchema() {
        assertThatThrownBy(() -> this.jdbc.execute("ALTER TABLE customers ADD COLUMN sneaky INT"))
                .rootCause().hasMessageContaining("must be owner");
    }

    @Test
    void missingCustomerIsProblemJson() {
        ResponseEntity<String> response = get(999_999);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(response.getHeaders().getContentType()).isEqualTo(MediaType.APPLICATION_PROBLEM_JSON);
        assertThat(json(response).get("title").asString()).isEqualTo("Customer not found");
        assertThat(response.getHeaders().getFirst("Deprecation")).isEqualTo("@1797811200");
        assertThat(response.getHeaders().getFirst("Sunset")).isEqualTo("Wed, 30 Jun 2027 00:00:00 GMT");
        assertThat(response.getHeaders().getFirst(HttpHeaders.LINK))
                .isEqualTo("</v2/customers/999999>; rel=\"successor-version\"");
    }

    @Test
    void healthAndMetricsAreOpenButTheApiIsNot() {
        RestClient anonymous = RestClient.builder().baseUrl("http://127.0.0.1:" + this.port)
                .defaultStatusHandler(status -> true, (request, response) -> { }).build();

        ResponseEntity<String> readiness = anonymous.get().uri("/actuator/health/readiness").retrieve()
                .toEntity(String.class);
        assertThat(readiness.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(readiness.getBody()).contains("\"UP\"");

        get(1); // make sure at least one request metric exists
        assertThat(anonymous.get().uri("/actuator/prometheus").retrieve().body(String.class))
                .contains("http_server_requests_seconds");

        assertThat(anonymous.get().uri("/v1/customers/1").retrieve().toBodilessEntity().getStatusCode())
                .isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(anonymous.get().uri("/actuator/env").retrieve().toBodilessEntity().getStatusCode())
                .as("unexposed actuator endpoints stay closed").isIn(HttpStatus.UNAUTHORIZED, HttpStatus.NOT_FOUND);
    }

    /**
     * Exports the two OpenAPI documents (§15.4.3): v1 and v2, one springdoc group each.
     * CI diffs them against contracts/ (§14).
     */
    @Test
    void exportsOpenApiSpecs() throws IOException {
        RestClient anonymous = RestClient.create("http://127.0.0.1:" + this.port);   // docs need no key
        // Bytes, not String: the YAML response has no charset, and decoding it with the
        // HTTP default (ISO-8859-1) would corrupt non-ASCII characters.
        byte[] v1Spec = anonymous.get().uri("/v3/api-docs.yaml/v1").retrieve().body(byte[].class);
        String v1 = new String(v1Spec, StandardCharsets.UTF_8);
        assertThat(v1).contains("/v1/customers", "/v1/customers/{customerId}", "title: customer-service API",
                "version: v1", "§4.2", "operationId: create", "operationId: get", "operationId: update",
                "operationId: delete", "deprecated: true");
        assertThat(v1).doesNotContain("/v2/customers");

        byte[] v2Spec = anonymous.get().uri("/v3/api-docs.yaml/v2").retrieve().body(byte[].class);
        String v2 = new String(v2Spec, StandardCharsets.UTF_8);
        assertThat(v2).contains("/v2/customers", "/v2/customers/{customerId}", "title: customer-service API",
                "version: v2");
        assertThat(v2).doesNotContain("/v1/customers", "deprecated: true");
        // Consumers must see the email rule in the contract, on create and on patch.
        JsonNode schemas = this.objectMapper.readTree(anonymous.get().uri("/v3/api-docs/v2").retrieve()
                .body(byte[].class)).get("components").get("schemas");
        for (String schema : List.of("CreateCustomerRequestV2", "UpdateCustomerRequestV2")) {
            assertThat(schemas.get(schema).get("properties").get("email").get("pattern").asString()).as(schema)
                    .isEqualTo(CustomerEmailFormat.REGEX);
        }

        Path target = Path.of("target", "openapi");
        Files.createDirectories(target);
        Files.write(target.resolve("customer-service-v1.yaml"), v1Spec);
        Files.write(target.resolve("customer-service-v2.yaml"), v2Spec);
    }

    private ResponseEntity<String> post(String body) {
        return this.client.post().uri("/v1/customers").contentType(MediaType.APPLICATION_JSON).body(body)
                .retrieve().toEntity(String.class);
    }

    private ResponseEntity<String> v2Post(String body) {
        return this.client.post().uri("/v2/customers").contentType(MediaType.APPLICATION_JSON).body(body)
                .retrieve().toEntity(String.class);
    }

    private ResponseEntity<String> get(long id) {
        return this.client.get().uri("/v1/customers/{id}", id).retrieve().toEntity(String.class);
    }

    private JsonNode json(ResponseEntity<String> response) {
        return this.objectMapper.readTree(response.getBody());
    }
}
