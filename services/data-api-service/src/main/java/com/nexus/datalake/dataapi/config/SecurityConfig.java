package com.nexus.datalake.dataapi.config;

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
 * Every Data API endpoint is a GET for the {@code analyst} or {@code support_agent} key
 * (spec §7.6, §13). What a support agent sees in addition (the unmasked email) is decided in
 * the Customer 360 service, where the access is also logged.
 */
@Configuration(proxyBeanMethods = false)
public class SecurityConfig {

    @Bean
    SecurityFilterChain securityFilterChain(HttpSecurity http, ApiKeyProperties apiKeys, ObjectMapper objectMapper)
            throws Exception {
        return ApiKeySecurity.apply(http, apiKeys, objectMapper)
                .authorizeHttpRequests(authorize -> authorize
                        .requestMatchers(HttpMethod.GET, "/v1/**")
                        .hasAnyRole(ApiKeyRole.ANALYST.name(), ApiKeyRole.SUPPORT_AGENT.name())
                        .anyRequest().denyAll())
                .build();
    }
}
