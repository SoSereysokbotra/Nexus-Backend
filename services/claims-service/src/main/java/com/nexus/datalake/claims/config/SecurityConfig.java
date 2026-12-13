package com.nexus.datalake.claims.config;

import com.nexus.datalake.common.security.ApiKeyProperties;
import com.nexus.datalake.common.security.ApiKeyRole;
import com.nexus.datalake.common.security.ApiKeySecurity;
import tools.jackson.databind.ObjectMapper;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.web.SecurityFilterChain;

/**
 * The write endpoints need the {@code simulator} key and the extraction endpoint
 * ({@code GET /v1/claims}) the read-only {@code extractor} key (spec §4.5, §13). The shared
 * setup (open health/metrics/docs, problem+json 401/403) comes from {@link ApiKeySecurity}.
 */
@Configuration(proxyBeanMethods = false)
public class SecurityConfig {

    @Bean
    SecurityFilterChain securityFilterChain(HttpSecurity http, ApiKeyProperties apiKeys, ObjectMapper objectMapper)
            throws Exception {
        return ApiKeySecurity.apply(http, apiKeys, objectMapper)
                .authorizeHttpRequests(authorize -> authorize
                        // The collection is the extraction API; every other /v1 path writes.
                        .requestMatchers(HttpMethod.GET, "/v1/claims").hasRole(ApiKeyRole.EXTRACTOR.name())
                        .requestMatchers("/v1/**").hasRole(ApiKeyRole.SIMULATOR.name())
                        .anyRequest().denyAll())
                .build();
    }
}
