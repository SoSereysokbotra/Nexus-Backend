package com.nexus.datalake.common.chaos;

import tools.jackson.databind.ObjectMapper;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication.Type;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;
import org.springframework.core.Ordered;

/**
 * Registers the guarded {@code chaos} profile (spec §4.7, §13). It is off by default: the
 * auto-configuration only applies when the Spring profile {@code chaos} is active, which a
 * chaos-only Compose override turns on (infrastructure/compose/chaos.yml).
 */
@AutoConfiguration
@ConditionalOnWebApplication(type = Type.SERVLET)
@Profile("chaos")
public class ChaosAutoConfiguration {

    /** Runs after {@code CorrelationIdFilter} (HIGHEST_PRECEDENCE + 10), before Spring Security (-100). */
    static final int CHAOS_FILTER_ORDER = Ordered.HIGHEST_PRECEDENCE + 20;

    @Bean
    @ConditionalOnMissingBean
    ChaosState chaosState() {
        return new ChaosState();
    }

    @Bean
    @ConditionalOnMissingBean
    ChaosController chaosController(ChaosState state) {
        return new ChaosController(state);
    }

    @Bean
    @ConditionalOnMissingBean(ChaosFilter.class)
    FilterRegistrationBean<ChaosFilter> chaosFilter(ChaosState state, ObjectMapper objectMapper) {
        FilterRegistrationBean<ChaosFilter> registration = new FilterRegistrationBean<>(new ChaosFilter(state, objectMapper));
        registration.setOrder(CHAOS_FILTER_ORDER);
        return registration;
    }
}
