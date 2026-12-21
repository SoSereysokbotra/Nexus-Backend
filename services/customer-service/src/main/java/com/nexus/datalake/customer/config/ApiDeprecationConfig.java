package com.nexus.datalake.customer.config;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;

/**
 * Registers the v1 deprecation header filter and binds its dates from configuration.
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(ApiDeprecationProperties.class)
public class ApiDeprecationConfig {

    /**
     * Runs before Spring Security's filter chain (order -100), after the shared
     * CorrelationIdFilter (+10), so 400, 404, 401 and 403 under /v1/customers also get the
     * deprecation headers.
     */
    static final int FILTER_ORDER = Ordered.HIGHEST_PRECEDENCE + 20;

    @Bean
    FilterRegistrationBean<DeprecationHeadersFilter> deprecationHeadersFilter(ApiDeprecationProperties properties) {
        FilterRegistrationBean<DeprecationHeadersFilter> registration =
                new FilterRegistrationBean<>(new DeprecationHeadersFilter(properties));
        registration.setOrder(FILTER_ORDER);
        return registration;
    }
}
