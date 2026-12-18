package com.nexus.datalake.dataapi.config;

import com.nexus.datalake.dataapi.cache.GoldCache;
import com.nexus.datalake.dataapi.domain.FreshnessPolicy;
import io.micrometer.core.instrument.MeterRegistry;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class DomainConfig {

    @Bean
    FreshnessPolicy freshnessPolicy(DataApiProperties properties) {
        return new FreshnessPolicy(properties.freshnessLimit());
    }

    @Bean
    GoldCache goldCache(DataApiProperties properties, MeterRegistry registry) {
        return new GoldCache(properties.cacheTtl(), properties.cacheSize(), registry);
    }
}
