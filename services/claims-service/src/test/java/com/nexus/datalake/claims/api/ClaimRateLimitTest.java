package com.nexus.datalake.claims.api;

import static org.hamcrest.Matchers.matchesPattern;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;

import com.nexus.datalake.claims.config.RateLimitInterceptor;
import com.nexus.datalake.claims.config.SecurityConfig;
import com.nexus.datalake.claims.config.WebConfig;
import com.nexus.datalake.claims.service.ClaimExtractionService;
import com.nexus.datalake.claims.service.ClaimService;
import com.nexus.datalake.claims.service.ExtractionRateLimiter;
import com.nexus.datalake.common.autoconfigure.NexusCommonAutoConfiguration;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

/**
 * The extraction API's rate limit (spec §4.5): over the limit is 429 with {@code Retry-After},
 * and the body is problem+json. The limit is 2 per second here, so the test does not have to
 * make ten requests to reach the edge, and the clock is frozen so nothing refills. Each test
 * gets a fresh context, and so a fresh bucket.
 */
@WebMvcTest(controllers = ClaimController.class, properties = {
        "nexus.security.api-keys.extractor=test-extractor-key",
        "nexus.claims.rate-limit-per-second=2" })
@Import({ SecurityConfig.class, WebConfig.class, RateLimitInterceptor.class, ExtractionRateLimiter.class,
        ClaimRateLimitTest.FixedClock.class })
@ImportAutoConfiguration(NexusCommonAutoConfiguration.class)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class ClaimRateLimitTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class FixedClock {

        @Bean
        Clock clock() {
            return Clock.fixed(Instant.parse("2026-12-13T10:00:00Z"), ZoneOffset.UTC);
        }
    }

    private static final String KEY = "test-extractor-key";

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private ClaimService claims;

    @MockitoBean
    private ClaimExtractionService extraction;

    @Test
    void twoRequestsPassAndTheThirdGets429WithRetryAfter() throws Exception {
        when(this.extraction.page(any(), any(), eq(500)))
                .thenReturn(new ClaimExtractionService.Page(List.of(), null, Instant.parse("2026-12-13T10:00:00Z")));

        for (int allowed = 0; allowed < 2; allowed++) {
            this.mockMvc.perform(extract(KEY)).andExpect(status().isOk());
        }

        this.mockMvc.perform(extract(KEY))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().string(HttpHeaders.RETRY_AFTER, matchesPattern("\\d+")))
                .andExpect(jsonPath("$.title").value("Too many requests"))
                .andExpect(jsonPath("$.status").value(HttpStatus.TOO_MANY_REQUESTS.value()));
    }

    @Test
    void authenticationComesBeforeTheLimit() throws Exception {
        this.mockMvc.perform(extract("not-a-configured-key")).andExpect(status().isUnauthorized());
        this.mockMvc.perform(get("/v1/claims")).andExpect(status().isUnauthorized());

        // Those two did not spend the configured key's bucket.
        when(this.extraction.page(any(), any(), eq(500)))
                .thenReturn(new ClaimExtractionService.Page(List.of(), null, Instant.parse("2026-12-13T10:00:00Z")));
        this.mockMvc.perform(extract(KEY)).andExpect(status().isOk());
        this.mockMvc.perform(extract(KEY)).andExpect(status().isOk());
        this.mockMvc.perform(extract(KEY)).andExpect(status().isTooManyRequests());
    }

    @Test
    void schemeCasingAndExtraWhitespaceShareTheSameBucket() throws Exception {
        when(this.extraction.page(any(), any(), eq(500)))
                .thenReturn(new ClaimExtractionService.Page(List.of(), null, Instant.parse("2026-12-13T10:00:00Z")));

        this.mockMvc.perform(get("/v1/claims").header(HttpHeaders.AUTHORIZATION, "ApiKey " + KEY))
                .andExpect(status().isOk());
        this.mockMvc.perform(get("/v1/claims").header(HttpHeaders.AUTHORIZATION, "apikey  " + KEY))
                .andExpect(status().isOk());
        this.mockMvc.perform(get("/v1/claims").header(HttpHeaders.AUTHORIZATION, "ApiKey\t" + KEY))
                .andExpect(status().isTooManyRequests());
    }

    private static MockHttpServletRequestBuilder extract(String key) {
        return get("/v1/claims").header(HttpHeaders.AUTHORIZATION, "ApiKey " + key);
    }
}
