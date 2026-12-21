package com.nexus.datalake.customer.config;

import java.time.LocalDate;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Dates for the v1 deprecation headers (spec §11). Values are ISO local dates, taken at
 * 00:00 UTC. The defaults are deprecated 2026-12-21 and sunset 2027-06-30. Nothing is
 * switched off at the sunset date.
 */
@ConfigurationProperties(prefix = "nexus.api.deprecation")
public record ApiDeprecationProperties(LocalDate deprecatedDate, LocalDate sunsetDate) {

    public static final LocalDate DEFAULT_DEPRECATED_DATE = LocalDate.of(2026, 12, 21);

    public static final LocalDate DEFAULT_SUNSET_DATE = LocalDate.of(2027, 6, 30);

    public ApiDeprecationProperties {
        deprecatedDate = deprecatedDate != null ? deprecatedDate : DEFAULT_DEPRECATED_DATE;
        sunsetDate = sunsetDate != null ? sunsetDate : DEFAULT_SUNSET_DATE;
    }
}
