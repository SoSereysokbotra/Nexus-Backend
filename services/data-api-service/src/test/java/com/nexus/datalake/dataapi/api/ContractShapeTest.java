package com.nexus.datalake.dataapi.api;

import java.io.IOException;
import java.io.Reader;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.nexus.datalake.dataapi.domain.Exclusion;
import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.domain.Money;
import com.nexus.datalake.dataapi.domain.PageMeta;
import com.nexus.datalake.dataapi.service.Catalogue;
import com.nexus.datalake.dataapi.view.ClaimsView;
import com.nexus.datalake.dataapi.view.CustomerView;
import com.nexus.datalake.dataapi.view.DatasetView;
import com.nexus.datalake.dataapi.view.DelinquencyView;
import com.nexus.datalake.dataapi.view.PlatformView;
import com.nexus.datalake.dataapi.view.QualityView;
import com.nexus.datalake.dataapi.view.RevenueView;
import com.nexus.datalake.dataapi.view.RunView;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.yaml.snakeyaml.Yaml;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Every answer has the contract's field names (contracts/data-api/data-api-v1.yaml): all the
 * required ones, and none the contract does not list. Values and types are checked against the
 * running service by the Python contract test; this catches a renamed or forgotten field here.
 */
class ContractShapeTest {

    static final Path CONTRACT = Path.of("..", "..", "contracts", "data-api", "data-api-v1.yaml");

    static Map<String, Object> schemas;

    static final JsonMapper JSON = JsonMapper.builder().build();

    static final Freshness FRESHNESS = Freshness.of(LocalDate.EPOCH, Instant.EPOCH, "1");

    static final Money MONEY = Money.of(BigDecimal.ONE);

    @BeforeAll
    @SuppressWarnings("unchecked")
    static void readContract() throws IOException {
        try (Reader reader = Files.newBufferedReader(CONTRACT)) {
            Map<String, Object> contract = new Yaml().load(reader);
            schemas = (Map<String, Object>) ((Map<String, Object>) contract.get("components")).get("schemas");
        }
    }

    static RunView.Summary run() {
        return new RunView.Summary("r", "SILVER", "FAILED", "crm", "customers", Instant.EPOCH, null, 1, null, "X");
    }

    static Arguments shape(String schema, Object answer) {
        return Arguments.of(schema, answer);
    }

    static List<Arguments> answers() {
        QualityView.Rule rule = new QualityView.Rule("CUS-002", "customers", "crm", "error", "regex", 1, 0,
                Instant.EPOCH, "r", 0.0);
        DatasetView.Summary summary = new DatasetView.Summary("customer_360", "lake.gold.customer_360", "q", 1, null,
                "o", "g", "r", 1L, "FRESH", FRESHNESS, List.of(new Exclusion("orphan_claims", 1, null)));
        return List.of(
                shape("Freshness", FRESHNESS),
                shape("Money", MONEY),
                shape("PageMeta", new PageMeta(1, 1, 1, 1)),
                shape("Exclusions", new Exclusion("orphan_claims", 1, null)),
                shape("PlatformSummary", new PlatformView.Summary(FRESHNESS, Instant.EPOCH,
                        new PlatformView.Runs(1, 1, 0, 0, run()),
                        new PlatformView.GoldPublish("NEVER", null, null, null, 0, null),
                        new PlatformView.Datasets(1, 1, 0, 0), new PlatformView.Streams(2, 2, 0, 0),
                        new PlatformView.Quarantine(0, Map.of("OPEN", 0L)))),
                shape("GoldPublish", new PlatformView.GoldPublish("NEVER", null, null, null, 0, null)),
                shape("RunSummary", run()),
                shape("RunDetail", new RunView.Detail("r", "SILVER", "FAILED", "crm", "customers", Instant.EPOCH, null,
                        1, null, null, FRESHNESS, null, null, null, null, null, null, null, null, null, null, null, null,
                        List.of(rule), null)),
                shape("RunPage", new RunView.Page(FRESHNESS, List.of(run()), new PageMeta(1, 1, 1, 1), "startedAt:desc")),
                shape("RuleResult", rule),
                shape("QualityReport", new QualityView(FRESHNESS, List.of(rule),
                        new QualityView.Quarantine(0, Map.of("OPEN", 0L)),
                        new QualityView.Gate(0.05, List.of(new QualityView.GateEntity("customers", 0.0, false))))),
                shape("StreamList", new PlatformView.StreamList(FRESHNESS, List.of())),
                shape("StreamHealth", new PlatformView.Stream("s", "HEALTHY", null, null,
                        List.of(new PlatformView.Check("connector", "HEALTHY", null)))),
                shape("DatasetColumn", new Catalogue.Column("c", "bigint", "d", false, null)),
                shape("DatasetSummary", summary),
                shape("Dataset", new DatasetView(summary, List.of(), List.of(), null, List.of())),
                shape("DatasetList", new DatasetView.ListView(FRESHNESS, List.of(summary))),
                shape("RevenueMonth", new RevenueView.Month(LocalDate.EPOCH, "AUTO", 1, MONEY, MONEY, MONEY)),
                shape("RevenueTotals", new RevenueView.Totals(LocalDate.EPOCH, LocalDate.EPOCH, 1, 1, MONEY, MONEY,
                        MONEY)),
                shape("ClaimsRow", new ClaimsView.Row(LocalDate.EPOCH, "AUTO", "THEFT", 1, MONEY, MONEY, null, null,
                        null, null, 0)),
                shape("ClaimsByType", new ClaimsView.ByType("AUTO", 1, MONEY, MONEY, null, null, null, null, 0)),
                shape("ClaimsTotals", new ClaimsView.Totals(1, MONEY, MONEY, null, null, null, null, 0, List.of())),
                shape("DelinquencyRow", new DelinquencyView.Row(LocalDate.EPOCH, 1, 1, 1, MONEY, 1, "1-30", null)),
                shape("DelinquencyBucketTotal", new DelinquencyView.BucketTotal("1-30", 1, MONEY)),
                shape("DelinquencyTotals", new DelinquencyView.Totals(LocalDate.EPOCH, 1, MONEY, List.of())),
                shape("DelinquencyResponse", new DelinquencyView(FRESHNESS, LocalDate.EPOCH, List.of(),
                        new PageMeta(1, 1, 0, 0), new DelinquencyView.Totals(LocalDate.EPOCH, 0, MONEY, List.of()),
                        "daysOverdue:desc")),
                shape("Customer360", new CustomerView(FRESHNESS, 1, "n", null, "e@x.org", "GB", null, 0, MONEY, MONEY,
                        MONEY, MONEY, 0, MONEY, null, false)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("answers")
    @SuppressWarnings("unchecked")
    void hasTheContractsFields(String schema, Object answer) {
        Map<String, Object> json = JSON.convertValue(answer, Map.class);
        Set<String> properties = new HashSet<>();
        Set<String> required = new HashSet<>();
        collect(schemas.get(schema), properties, required);
        assertThat(properties).as(schema + " in the contract").isNotEmpty();
        assertThat(json.keySet()).as(schema + ": fields not in the contract").isSubsetOf(properties);
        assertThat(json.keySet()).as(schema + ": required fields missing").containsAll(required);
    }

    @SuppressWarnings("unchecked")
    static void collect(Object node, Set<String> properties, Set<String> required) {
        Map<String, Object> schema = (Map<String, Object>) node;
        if (schema.containsKey("$ref")) {
            String name = ((String) schema.get("$ref")).substring("#/components/schemas/".length());
            collect(schemas.get(name), properties, required);
        }
        if (schema.containsKey("allOf")) {
            for (Object part : (List<Object>) schema.get("allOf")) {
                collect(part, properties, required);
            }
        }
        if (schema.containsKey("properties")) {
            properties.addAll(((Map<String, Object>) schema.get("properties")).keySet());
        }
        if (schema.containsKey("required")) {
            required.addAll((List<String>) schema.get("required"));
        }
    }
}
