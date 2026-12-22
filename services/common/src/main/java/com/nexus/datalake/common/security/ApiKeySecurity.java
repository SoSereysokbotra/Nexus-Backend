package com.nexus.datalake.common.security;

import tools.jackson.databind.ObjectMapper;

import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.authentication.AnonymousAuthenticationFilter;

/**
 * The security setup every service shares (spec §13). A service calls {@link #apply} and
 * then adds only its own endpoint rules, ending with {@code anyRequest().denyAll()}:
 *
 * <pre>
 * &#64;Bean
 * SecurityFilterChain securityFilterChain(HttpSecurity http, ApiKeyProperties keys, ObjectMapper mapper) {
 *     return ApiKeySecurity.apply(http, keys, mapper)
 *             .authorizeHttpRequests(authorize -> authorize
 *                     .requestMatchers("/v1/**").hasRole(ApiKeyRole.SIMULATOR.name())
 *                     .anyRequest().denyAll())
 *             .build();
 * }
 * </pre>
 *
 * <p>What it sets up:
 * <ul>
 * <li>stateless API-key authentication ({@code Authorization: ApiKey <key>}); no sessions,
 * cookies, CSRF, basic or form login</li>
 * <li>401 and 403 as problem+json</li>
 * <li>open: health, info and Prometheus actuator endpoints, the OpenAPI document and
 * Swagger UI, and {@code /error}. They are read inside the Docker network; on the host the
 * port is bound to 127.0.0.1.</li>
 * <li>admin: {@code /chaos/**}, the chaos profile control endpoint (it exists only under the
 * {@code chaos} profile).</li>
 * </ul>
 */
public final class ApiKeySecurity {

    /** Paths open without a key, in every service. */
    public static final String[] OPEN_PATHS = {
            "/actuator/health", "/actuator/health/**", "/actuator/info", "/actuator/prometheus",
            "/v3/api-docs", "/v3/api-docs/**", "/v3/api-docs.yaml", "/swagger-ui/**", "/swagger-ui.html",
            "/error" };

    private ApiKeySecurity() {
    }

    public static HttpSecurity apply(HttpSecurity http, ApiKeyProperties apiKeys, ObjectMapper objectMapper) {
        ApiKeyAuthenticationEntryPoint entryPoint = new ApiKeyAuthenticationEntryPoint(objectMapper);
        return http
                .csrf(AbstractHttpConfigurer::disable)
                .httpBasic(AbstractHttpConfigurer::disable)
                .formLogin(AbstractHttpConfigurer::disable)
                .logout(AbstractHttpConfigurer::disable)
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                // Not a bean on purpose: as a bean, Boot would also register it as a servlet filter.
                .addFilterBefore(new ApiKeyAuthenticationFilter(apiKeys, entryPoint),
                        AnonymousAuthenticationFilter.class)
                .exceptionHandling(handling -> handling
                        .authenticationEntryPoint(entryPoint)
                        .accessDeniedHandler(new ApiKeyAccessDeniedHandler(objectMapper)))
                .authorizeHttpRequests(authorize -> authorize
                        .requestMatchers("/chaos", "/chaos/**").hasRole(ApiKeyRole.ADMIN.name())
                        .requestMatchers(OPEN_PATHS).permitAll());
    }
}
