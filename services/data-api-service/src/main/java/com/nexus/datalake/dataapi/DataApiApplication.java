package com.nexus.datalake.dataapi;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.boot.security.autoconfigure.UserDetailsServiceAutoConfiguration;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Data API (spec §7.6, ADR-022): read-only answers about the platform and its Gold datasets,
 * for applications and the dashboard. Gold is read through Trino, the run history from
 * {@code platform_meta}. Nothing here writes to the lake.
 *
 * <p>Callers authenticate with API keys only (§13), so Boot's default user is switched off.
 */
@SpringBootApplication(exclude = UserDetailsServiceAutoConfiguration.class)
@ConfigurationPropertiesScan
@EnableScheduling
public class DataApiApplication {

    public static void main(String[] args) {
        SpringApplication.run(DataApiApplication.class, args);
    }
}
