package com.nexus.datalake.claims.api;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;

import com.nexus.datalake.claims.config.SecurityConfig;
import com.nexus.datalake.claims.domain.Claim;
import com.nexus.datalake.claims.domain.Claim.Adjuster;
import com.nexus.datalake.claims.service.ClaimExtractionService;
import com.nexus.datalake.claims.service.ClaimRuleException;
import com.nexus.datalake.claims.service.ClaimService;
import com.nexus.datalake.claims.service.ExtractionRateLimiter;
import com.nexus.datalake.claims.service.NewClaim;
import com.nexus.datalake.common.autoconfigure.NexusCommonAutoConfiguration;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = ClaimController.class, properties = {
        "nexus.security.api-keys.simulator=" + ClaimControllerTest.SIMULATOR_KEY,
        "nexus.security.api-keys.extractor=" + ClaimControllerTest.EXTRACTOR_KEY })
@Import({ SecurityConfig.class, ClaimControllerTest.LimiterConfig.class })
@ImportAutoConfiguration(NexusCommonAutoConfiguration.class)
class ClaimControllerTest {

    /** The MVC slice has no Mongo config, so it needs the clock and the limiter the app provides. */
    @TestConfiguration(proxyBeanMethods = false)
    static class LimiterConfig {

        @Bean
        Clock clock() {
            return Clock.fixed(Instant.parse("2026-12-13T10:00:00Z"), ZoneOffset.UTC);
        }

        @Bean
        ExtractionRateLimiter extractionRateLimiter(Clock clock) {
            return new ExtractionRateLimiter(10, clock);
        }
    }

    static final String SIMULATOR_KEY = "test-simulator-key";

    static final String EXTRACTOR_KEY = "test-extractor-key";

    private static final Instant AT = Instant.parse("2026-11-29T10:15:00Z");

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private ClaimService service;

    @MockitoBean
    private ClaimExtractionService extraction;

    @Autowired
    private tools.jackson.databind.ObjectMapper objectMapper;

    private java.util.Map<String, Object> item(String json) {
        return (java.util.Map<String, Object>) this.objectMapper.readValue(json, java.util.Map.class);
    }

    @Test
    void fileReturns201WithTheClaimNumberInTheLocation() throws Exception {
        when(this.service.file(any(NewClaim.class))).thenReturn(claim("SUBMITTED"));

        this.mockMvc.perform(withKey(post("/v1/claims"), SIMULATOR_KEY).content("""
                {"customerId": 501, "policyId": 9012, "claimType": "COLLISION", "incidentDate": "2026-11-28",
                 "claimAmount": 4200.00, "documents": [{"type": "PHOTO", "uri": "s3://docs/1.jpg"}]}"""))
                .andExpect(status().isCreated())
                .andExpect(header().string(HttpHeaders.LOCATION, "http://localhost/v1/claims/CLM-2026-004512"))
                .andExpect(jsonPath("$.claimId").value("CLM-2026-004512"))
                .andExpect(jsonPath("$.statusHistory[0].status").value("SUBMITTED"));
        verify(this.service).file(new NewClaim(501L, 9012L, "COLLISION", LocalDate.of(2026, 11, 28),
                new BigDecimal("4200.00"), List.of(new Claim.ClaimDocument("PHOTO", "s3://docs/1.jpg"))));
    }

    @Test
    void fileValidatesTheRequest() throws Exception {
        this.mockMvc.perform(withKey(post("/v1/claims"), SIMULATOR_KEY).content("""
                {"claimType": "collision", "claimAmount": 0, "documents": [{"type": ""}]}"""))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.customerId").exists())
                .andExpect(jsonPath("$.errors.policyId").exists())
                .andExpect(jsonPath("$.errors.claimType").exists())
                .andExpect(jsonPath("$.errors.incidentDate").exists())
                .andExpect(jsonPath("$.errors.claimAmount").exists())
                .andExpect(jsonPath("$.errors['documents[0].type']").exists());
        verifyNoInteractions(this.service);
    }

    @Test
    void reviewNeedsAnAdjuster() throws Exception {
        this.mockMvc.perform(withKey(post("/v1/claims/CLM-1/review"), SIMULATOR_KEY).content("{}"))
                .andExpect(status().isBadRequest());

        when(this.service.review("CLM-1", new Adjuster("ADJ-17", "Sam Lee"))).thenReturn(claim("UNDER_REVIEW"));
        this.mockMvc.perform(withKey(post("/v1/claims/CLM-1/review"), SIMULATOR_KEY).content("""
                {"adjusterId": "ADJ-17", "adjusterName": "Sam Lee"}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UNDER_REVIEW"));
    }

    @Test
    void approveOverTheClaimedAmountIs422() throws Exception {
        when(this.service.approve("CLM-1", new BigDecimal("5000.00")))
                .thenThrow(new ClaimRuleException("approvedAmount 5000.00 exceeds claimAmount 4200.00"));

        this.mockMvc.perform(withKey(post("/v1/claims/CLM-1/approve"), SIMULATOR_KEY).content("""
                {"approvedAmount": 5000.00}"""))
                .andExpect(status().isUnprocessableContent())
                .andExpect(jsonPath("$.title").value("Claim rule violated"));
    }

    @Test
    void rejectPayAndGet() throws Exception {
        when(this.service.reject("CLM-1")).thenReturn(claim("REJECTED"));
        when(this.service.pay("CLM-2")).thenReturn(claim("PAID"));
        when(this.service.get("CLM-3")).thenReturn(claim("APPROVED"));

        this.mockMvc.perform(withKey(post("/v1/claims/CLM-1/reject"), SIMULATOR_KEY)).andExpect(status().isOk());
        this.mockMvc.perform(withKey(post("/v1/claims/CLM-2/pay"), SIMULATOR_KEY)).andExpect(status().isOk());
        this.mockMvc.perform(withKey(get("/v1/claims/CLM-3"), SIMULATOR_KEY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("APPROVED"));
    }

    @Test
    void extractorKeyCannotUseTheWriteApi() throws Exception {
        this.mockMvc.perform(withKey(post("/v1/claims/CLM-1/pay"), EXTRACTOR_KEY)).andExpect(status().isForbidden());
        this.mockMvc.perform(post("/v1/claims/CLM-1/pay")).andExpect(status().isUnauthorized());
        verifyNoInteractions(this.service);
    }

    @Test
    void extractorKeyReadsOnePageOfClaims() throws Exception {
        when(this.extraction.page(null, null, 2)).thenReturn(new ClaimExtractionService.Page(
                List.of(this.item("""
                        {"_id": {"$oid": "6a2b"}, "claim_id": "CLM-2026-004512",
                         "claim_amount": {"$numberDecimal": "4200.00"}}""")),
                "Y3Vyc29y", Instant.parse("2026-12-13T10:00:00Z")));

        this.mockMvc.perform(withKey(get("/v1/claims").param("limit", "2"), EXTRACTOR_KEY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.items[0].claim_id").value("CLM-2026-004512"))
                .andExpect(jsonPath("$.items[0]._id.$oid").value("6a2b"))
                .andExpect(jsonPath("$.items[0].claim_amount.$numberDecimal").value("4200.00"))
                .andExpect(jsonPath("$.nextCursor").value("Y3Vyc29y"))
                .andExpect(jsonPath("$.asOf").value("2026-12-13T10:00:00Z"));
    }

    @Test
    void extractionRejectsAnOutOfRangePageSizeAndABadInstant() throws Exception {
        this.mockMvc.perform(withKey(get("/v1/claims").param("limit", "1001"), EXTRACTOR_KEY))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.title").value("Invalid request"));
        this.mockMvc.perform(withKey(get("/v1/claims").param("updatedSince", "2026-12-13 10:00"), EXTRACTOR_KEY))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString("ISO-8601")));
        verifyNoInteractions(this.extraction);
    }

    @Test
    void onlyTheExtractorKeyReadsTheCollection() throws Exception {
        this.mockMvc.perform(withKey(get("/v1/claims"), SIMULATOR_KEY)).andExpect(status().isForbidden());
        this.mockMvc.perform(get("/v1/claims")).andExpect(status().isUnauthorized());
        verifyNoInteractions(this.extraction);
    }

    private static MockHttpServletRequestBuilder withKey(MockHttpServletRequestBuilder request, String key) {
        return request.header(HttpHeaders.AUTHORIZATION, "ApiKey " + key).contentType(MediaType.APPLICATION_JSON);
    }

    private static Claim claim(String status) {
        return new Claim(null, "CLM-2026-004512", 501L, 9012L, "COLLISION", "2026-11-28", AT,
                new BigDecimal("4200.00"), null, status, List.of(new Claim.StatusChange("SUBMITTED", AT)), null,
                List.of(), AT);
    }
}
