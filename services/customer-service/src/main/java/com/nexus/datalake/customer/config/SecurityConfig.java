package com.nexus.datalake.customer.config;

import com.nexus.datalake.common.security.ApiKeyProperties;
import com.nexus.datalake.common.security.ApiKeyRole;
import com.nexus.datalake.common.security.ApiKeySecurity;
import tools.jackson.databind.ObjectMapper;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.web.SecurityFilterChain;

/**
 * customer-service endpoints need the {@code simulator} key (spec §13): both v1 and v2.
 * The shared setup (open health/metrics/docs, problem+json 401/403) comes from
 * {@link ApiKeySecurity}. The grouped OpenAPI documents live under
 * {@code /v3/api-docs.yaml/<group>}, which the shared open paths do not cover, so they
 * are permitted here.
 */
@Configuration(proxyBeanMethods = false)
public class SecurityConfig {

    @Bean
    SecurityFilterChain securityFilterChain(HttpSecurity http, ApiKeyProperties apiKeys, ObjectMapper objectMapper)
            throws Exception {
        return ApiKeySecurity.apply(http, apiKeys, objectMapper)
                .authorizeHttpRequests(authorize -> authorize
                        .requestMatchers("/v3/api-docs.yaml/**").permitAll()
                        .requestMatchers("/v1/**", "/v2/**").hasRole(ApiKeyRole.SIMULATOR.name())
                        .anyRequest().denyAll())
                .build();
    }
}
