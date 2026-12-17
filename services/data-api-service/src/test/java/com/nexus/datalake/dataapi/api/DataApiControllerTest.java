package com.nexus.datalake.dataapi.api;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

import com.nexus.datalake.common.autoconfigure.NexusCommonAutoConfiguration;
import com.nexus.datalake.common.security.ApiKeyRole;
import com.nexus.datalake.dataapi.config.SecurityConfig;
import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.domain.Money;
import com.nexus.datalake.dataapi.error.BadFilterException;
import com.nexus.datalake.dataapi.error.UnavailableException;
import com.nexus.datalake.dataapi.service.ClaimsService;
import com.nexus.datalake.dataapi.service.CustomerService;
import com.nexus.datalake.dataapi.service.DatasetService;
import com.nexus.datalake.dataapi.service.DelinquencyService;
import com.nexus.datalake.dataapi.service.PlatformService;
import com.nexus.datalake.dataapi.service.RevenueService;
import com.nexus.datalake.dataapi.view.CustomerView;
import com.nexus.datalake.dataapi.view.RevenueView;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = { PlatformController.class, DatasetController.class, GoldController.class }, properties = {
        "nexus.security.api-keys.analyst=" + DataApiControllerTest.ANALYST_KEY,
        "nexus.security.api-keys.support-agent=" + DataApiControllerTest.SUPPORT_KEY,
        "nexus.security.api-keys.simulator=" + DataApiControllerTest.SIMULATOR_KEY })
@Import(SecurityConfig.class)
@ImportAutoConfiguration(NexusCommonAutoConfiguration.class)
class DataApiControllerTest {

    static final String ANALYST_KEY = "test-analyst-key";

    static final String SUPPORT_KEY = "test-support-key";

    static final String SIMULATOR_KEY = "test-simulator-key";

    static final Freshness FRESH = Freshness.of(LocalDate.parse("2026-12-17"), Instant.parse("2026-12-17T02:05:00Z"),
            "7001");

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private PlatformService platform;

    @MockitoBean
    private DatasetService datasets;

    @MockitoBean
    private RevenueService revenue;

    @MockitoBean
    private ClaimsService claims;

    @MockitoBean
    private DelinquencyService delinquency;

    @MockitoBean
    private CustomerService customers;

    static RevenueView revenue(Freshness freshness) {
        Money zero = Money.of(BigDecimal.ZERO);
        return new RevenueView(freshness, List.of(), new RevenueView.Totals(LocalDate.parse("2026-12-01"),
                LocalDate.parse("2026-12-01"), 0, 0, zero, zero, zero), List.of());
    }

    // ---- security ----

    @Test
    void noKeyIs401() throws Exception {
        this.mockMvc.perform(get("/v1/revenue/monthly")).andExpect(status().isUnauthorized());
        verifyNoInteractions(this.revenue);
    }

    @Test
    void aKeyForAnotherRoleIs403() throws Exception {
        this.mockMvc.perform(get("/v1/revenue/monthly").header("X-API-Key", SIMULATOR_KEY))
                .andExpect(status().isForbidden())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON));
    }

    @Test
    void theDataApiIsReadOnly() throws Exception {
        this.mockMvc.perform(post("/v1/revenue/monthly").header("X-API-Key", ANALYST_KEY))
                .andExpect(status().isForbidden());
    }

    @Test
    void theAnalystKeyWorksInEitherHeader() throws Exception {
        when(this.revenue.monthly(null, null, "AUTO")).thenReturn(revenue(FRESH));
        this.mockMvc.perform(get("/v1/revenue/monthly?policyType=AUTO").header("X-API-Key", ANALYST_KEY))
                .andExpect(status().isOk())
                .andExpect(header().doesNotExist(HttpHeaders.WARNING))
                .andExpect(jsonPath("$.freshness.snapshotId").value("7001"))
                .andExpect(jsonPath("$.freshness.publishedAt").value("2026-12-17T02:05:00Z"))
                .andExpect(jsonPath("$.freshness.staleReason").value(nullValue()))
                .andExpect(jsonPath("$.totals.netRevenue.amount").value("0.00"));
        this.mockMvc.perform(get("/v1/revenue/monthly?policyType=AUTO").header(HttpHeaders.AUTHORIZATION,
                "ApiKey " + ANALYST_KEY)).andExpect(status().isOk());
    }

    @Test
    void aStaleAnswerCarriesTheWarningHeader() throws Exception {
        when(this.revenue.monthly(null, null, null)).thenReturn(revenue(FRESH.markStale("old")));
        this.mockMvc.perform(get("/v1/revenue/monthly").header("X-API-Key", ANALYST_KEY))
                .andExpect(status().isOk())
                .andExpect(header().string(HttpHeaders.WARNING, "stale"))
                .andExpect(jsonPath("$.freshness.stale").value(true));
    }

    // ---- problems ----

    @Test
    void aBadFilterIs400NamingTheField() throws Exception {
        when(this.revenue.monthly(any(), any(), any())).thenThrow(new BadFilterException("policyType", "wrong"));
        this.mockMvc.perform(get("/v1/revenue/monthly?policyType=BOAT").header("X-API-Key", ANALYST_KEY))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.type").value(BadFilterException.TYPE))
                .andExpect(jsonPath("$.code").value("BAD_FILTER"))
                .andExpect(jsonPath("$.field").value("policyType"))
                .andExpect(jsonPath("$.status").value(400));
    }

    @Test
    void aNumberThatDoesNotParseIs400NamingTheField() throws Exception {
        this.mockMvc.perform(get("/v1/delinquency?page=two").header("X-API-Key", ANALYST_KEY))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.field").value("page"));
        this.mockMvc.perform(get("/v1/customers/abc/360").header("X-API-Key", ANALYST_KEY))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.field").value("id"));
    }

    @Test
    void anUnavailableStoreIs503() throws Exception {
        when(this.platform.summary()).thenThrow(new UnavailableException("The query engine", null));
        this.mockMvc.perform(get("/v1/platform/summary").header("X-API-Key", ANALYST_KEY))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("UPSTREAM_UNAVAILABLE"));
        when(this.platform.streams()).thenThrow(new QueryTimeoutException("down"));
        this.mockMvc.perform(get("/v1/platform/streams").header("X-API-Key", ANALYST_KEY))
                .andExpect(status().isServiceUnavailable());
    }

    // ---- customer 360 ----

    @Test
    void customer360PassesTheCallersRoleAndHidesAnAbsentEmail() throws Exception {
        CustomerView masked = new CustomerView(FRESH, 7, "Ada Lovelace", "a***@example.com", null, "GB", null, 1,
                Money.of(BigDecimal.TEN), Money.of(BigDecimal.TEN), Money.of(BigDecimal.ZERO), Money.of(BigDecimal.ZERO),
                0, Money.of(BigDecimal.ZERO), null, true);
        when(this.customers.customer360(7, ApiKeyRole.ANALYST)).thenReturn(masked);
        this.mockMvc.perform(get("/v1/customers/7/360").header("X-API-Key", ANALYST_KEY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.email").doesNotExist())
                .andExpect(jsonPath("$.region").value(nullValue()))
                .andExpect(jsonPath("$.isActiveCustomer").value(true));
        CustomerView unmasked = new CustomerView(FRESH, 7, "Ada Lovelace", "a***@example.com", "ada@example.com", "GB",
                null, 1, Money.of(BigDecimal.TEN), Money.of(BigDecimal.TEN), Money.of(BigDecimal.ZERO),
                Money.of(BigDecimal.ZERO), 0, Money.of(BigDecimal.ZERO), null, true);
        when(this.customers.customer360(7, ApiKeyRole.SUPPORT_AGENT)).thenReturn(unmasked);
        this.mockMvc.perform(get("/v1/customers/7/360").header("X-API-Key", SUPPORT_KEY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.email").value("ada@example.com"));
        verify(this.customers).customer360(7, ApiKeyRole.SUPPORT_AGENT);
    }
}
