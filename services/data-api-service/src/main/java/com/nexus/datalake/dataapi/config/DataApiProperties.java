package com.nexus.datalake.dataapi.config;

import java.time.Duration;

import org.jspecify.annotations.Nullable;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Settings of the Data API ({@code nexus.data-api.*}). Passwords come from the environment
 * only (§13).
 *
 * @param freshnessLimit    a Gold snapshot older than this is stale (§7.6): two daily runs
 * @param cacheTtl          how long an answer is reused; a new snapshot evicts it sooner
 * @param cacheSize         answers kept, in each of the fresh and last-good caches
 * @param gateThreshold     the DQ gate's quarantine rate limit (§8.5)
 * @param rulesDirectory    the DQ rule files ({@code data-quality/rules}), for each rule's check type
 * @param streamStaleAfter  a stream with no Bronze commit for this long is reported DEGRADED
 * @param connect           Kafka Connect, for the stream connectors' state
 * @param prometheus        Prometheus HTTP API, for stream consumer lag (optional monitoring)
 * @param meta              {@code platform_meta}, read as {@code platform_extract}
 * @param trino             Trino, as the Gold user and as the audited PII user
 */
@ConfigurationProperties("nexus.data-api")
public record DataApiProperties(
        @DefaultValue("48h") Duration freshnessLimit,
        @DefaultValue("24h") Duration cacheTtl,
        @DefaultValue("2000") int cacheSize,
        @DefaultValue("0.05") double gateThreshold,
        String rulesDirectory,
        @DefaultValue("15m") Duration streamStaleAfter,
        @DefaultValue Connect connect,
        @DefaultValue Prometheus prometheus,
        Meta meta,
        Trino trino) {

    public record Connect(@DefaultValue("http://kafka-connect:8083") String url,
            @DefaultValue("3s") Duration timeout) {
    }

    public record Prometheus(@DefaultValue("http://prometheus:9090") String url,
            @DefaultValue("2s") Duration timeout) {
    }

    public record Meta(String url, String username, @Nullable String password,
            @DefaultValue("4") int poolSize) {
    }

    /**
     * @param connectionTimeout how long a request waits for a free connection from the pool
     * @param requestTimeout    the driver's limit on one HTTP call to Trino, retries included
     *                          (its {@code timeout}, 30 s by default): with Trino stopped, the
     *                          first query waited that long for its 503
     */
    public record Trino(String url, @DefaultValue("data-api") String user,
            @DefaultValue("data-api-pii") String piiUser, @DefaultValue("4") int poolSize,
            @DefaultValue("3s") Duration connectionTimeout, @DefaultValue("4s") Duration requestTimeout) {
    }
}
