package com.nexus.datalake.common.security;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.security.authentication.AnonymousAuthenticationToken;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.core.context.SecurityContextHolder;

import static org.assertj.core.api.Assertions.assertThat;

class ApiKeyAuthenticationFilterTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    private ApiKeyProperties properties;

    private ApiKeyAuthenticationFilter filter;

    @BeforeEach
    void setUp() {
        this.properties = new ApiKeyProperties();
        this.properties.getApiKeys().setSimulator("simulator-key");
        this.properties.getApiKeys().setExtractor("extractor-key");
        this.properties.getApiKeys().setAdmin("admin-key");
        this.properties.getApiKeys().setAnalyst("analyst-key");
        this.properties.getApiKeys().setSupportAgent("support-key");
        this.filter = new ApiKeyAuthenticationFilter(this.properties, this.objectMapper);
    }

    @AfterEach
    void clearSecurityContext() {
        SecurityContextHolder.clearContext();
    }

    @Test
    void authenticatesAValidKeyWithItsRole() throws Exception {
        MockHttpServletRequest request = requestWithKey("extractor-key");
        MockHttpServletResponse response = new MockHttpServletResponse();
        AtomicReference<Authentication> seen = new AtomicReference<>();

        this.filter.doFilter(request, response, captureAuthentication(seen));

        assertThat(seen.get()).isNotNull();
        assertThat(seen.get().getPrincipal()).isEqualTo(ApiKeyRole.EXTRACTOR);
        assertThat(seen.get().getAuthorities())
                .extracting(authority -> authority.getAuthority())
                .containsExactly("ROLE_EXTRACTOR");
        assertThat(SecurityContextHolder.getContext().getAuthentication()).isNull();
    }

    @Test
    void authenticatesAValidKeyEvenIfAnAnonymousAuthenticationIsAlreadySet() throws Exception {
        // Spring Security's AnonymousAuthenticationFilter runs before AuthorizationFilter. If
        // this filter ends up after it, an anonymous token must not hide the presented key.
        SecurityContext context = SecurityContextHolder.createEmptyContext();
        context.setAuthentication(new AnonymousAuthenticationToken("key", "anonymousUser",
                List.of(new SimpleGrantedAuthority("ROLE_ANONYMOUS"))));
        SecurityContextHolder.setContext(context);
        AtomicReference<Authentication> seen = new AtomicReference<>();

        this.filter.doFilter(requestWithKey("simulator-key"), new MockHttpServletResponse(),
                captureAuthentication(seen));

        assertThat(seen.get().getPrincipal()).isEqualTo(ApiKeyRole.SIMULATOR);
    }

    @Test
    void mapsTheAdminRoleToItsAuthority() throws Exception {
        AtomicReference<Authentication> seen = new AtomicReference<>();

        this.filter.doFilter(requestWithKey("admin-key"), new MockHttpServletResponse(), captureAuthentication(seen));

        assertThat(seen.get().getAuthorities())
                .extracting(authority -> authority.getAuthority())
                .containsExactly("ROLE_ADMIN");
    }

    @Test
    void letsRequestsWithoutAKeyThroughUnauthenticated() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/actuator/health");
        AtomicReference<Authentication> seen = new AtomicReference<>();
        AtomicBoolean invoked = new AtomicBoolean(false);

        this.filter.doFilter(request, new MockHttpServletResponse(), (req, res) -> {
            invoked.set(true);
            seen.set(SecurityContextHolder.getContext().getAuthentication());
        });

        assertThat(invoked.get()).isTrue();
        assertThat(seen.get()).isNull();
    }

    @Test
    void rejectsAnUnknownKey() throws Exception {
        MockHttpServletResponse response = new MockHttpServletResponse();
        AtomicBoolean invoked = new AtomicBoolean(false);

        this.filter.doFilter(requestWithKey("guess"), response, (req, res) -> invoked.set(true));

        assertThat(invoked.get()).isFalse();
        assertThat(response.getStatus()).isEqualTo(401);
        assertThat(response.getHeader(HttpHeaders.WWW_AUTHENTICATE)).isEqualTo("ApiKey");
        assertThat(response.getContentType()).startsWith(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        JsonNode problem = this.objectMapper.readTree(response.getContentAsByteArray());
        assertThat(problem.get("status").asInt()).isEqualTo(401);
        assertThat(problem.get("title").asText()).isEqualTo("Unauthorized");
        assertThat(problem.get("instance").asText()).isEqualTo("/v1/policies");
    }

    @Test
    void rejectsAMalformedAuthorizationHeader() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/v1/policies");
        request.addHeader(HttpHeaders.AUTHORIZATION, "Basic dXNlcjpwYXNz");
        MockHttpServletResponse response = new MockHttpServletResponse();
        AtomicBoolean invoked = new AtomicBoolean(false);

        this.filter.doFilter(request, response, (req, res) -> invoked.set(true));

        assertThat(invoked.get()).isFalse();
        assertThat(response.getStatus()).isEqualTo(401);
        JsonNode problem = this.objectMapper.readTree(response.getContentAsByteArray());
        assertThat(problem.get("title").asText()).isEqualTo("Unauthorized");
    }

    @Test
    void rejectsAKeyWithoutAValue() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/v1/policies");
        request.addHeader(HttpHeaders.AUTHORIZATION, "ApiKey");
        MockHttpServletResponse response = new MockHttpServletResponse();

        this.filter.doFilter(request, response, (req, res) -> {
            throw new AssertionError("the filter chain must not be invoked");
        });

        assertThat(response.getStatus()).isEqualTo(401);
    }

    @Test
    void keepsAnAuthenticationSetByAnEarlierFilter() throws Exception {
        SecurityContext context = SecurityContextHolder.createEmptyContext();
        context.setAuthentication(UsernamePasswordAuthenticationToken.authenticated("existing", null,
                List.of(new SimpleGrantedAuthority("ROLE_SIMULATOR"))));
        SecurityContextHolder.setContext(context);
        AtomicReference<Authentication> seen = new AtomicReference<>();

        this.filter.doFilter(requestWithKey("admin-key"), new MockHttpServletResponse(), captureAuthentication(seen));

        assertThat(seen.get().getPrincipal()).isEqualTo("existing");
        assertThat(seen.get().getAuthorities())
                .extracting(authority -> authority.getAuthority())
                .containsExactly("ROLE_SIMULATOR");
    }

    @Test
    void acceptsTheKeyInTheXApiKeyHeader() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/v1/datasets");
        request.addHeader(ApiKeyAuthenticationFilter.API_KEY_HEADER, "analyst-key");
        AtomicReference<Authentication> seen = new AtomicReference<>();

        this.filter.doFilter(request, new MockHttpServletResponse(), captureAuthentication(seen));

        assertThat(seen.get().getPrincipal()).isEqualTo(ApiKeyRole.ANALYST);
    }

    @Test
    void rejectsAnUnknownKeyInTheXApiKeyHeader() throws Exception {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/v1/datasets");
        request.addHeader(ApiKeyAuthenticationFilter.API_KEY_HEADER, "nope");
        MockHttpServletResponse response = new MockHttpServletResponse();
        AtomicBoolean called = new AtomicBoolean();

        this.filter.doFilter(request, response, (req, res) -> called.set(true));

        assertThat(called).isFalse();
        assertThat(response.getStatus()).isEqualTo(401);
    }

    @Test
    void mapsTheSupportAgentRole() throws Exception {
        AtomicReference<Authentication> seen = new AtomicReference<>();

        this.filter.doFilter(requestWithKey("support-key"), new MockHttpServletResponse(), captureAuthentication(seen));

        assertThat(seen.get().getPrincipal()).isEqualTo(ApiKeyRole.SUPPORT_AGENT);
    }

    private static MockHttpServletRequest requestWithKey(String key) {
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/v1/policies");
        request.addHeader(HttpHeaders.AUTHORIZATION, "ApiKey " + key);
        request.setCharacterEncoding(StandardCharsets.UTF_8.name());
        return request;
    }

    private static FilterChain captureAuthentication(AtomicReference<Authentication> seen) {
        return (req, res) -> seen.set(SecurityContextHolder.getContext().getAuthentication());
    }
}
