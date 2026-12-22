package com.nexus.datalake.common.chaos;

/**
 * Fault settings for the {@code chaos} Spring profile (spec §4.7, §13): add latency, return
 * {@code 503} at a set rate, or refuse all requests (simulated outage). The defaults add no
 * fault; every value is bounded so a chaos run cannot hang a service for long.
 */
public record ChaosConfig(int latencyMs, double errorRate, boolean outage) {

    /** Longest delay added to one request. */
    public static final int MAX_LATENCY_MS = 5_000;

    /** No fault. */
    public static final ChaosConfig OFF = new ChaosConfig(0, 0.0, false);

    public ChaosConfig {
        if (latencyMs < 0 || latencyMs > MAX_LATENCY_MS) {
            throw new IllegalArgumentException("latencyMs must be between 0 and " + MAX_LATENCY_MS);
        }
        if (Double.isNaN(errorRate) || errorRate < 0.0 || errorRate > 1.0) {
            throw new IllegalArgumentException("errorRate must be between 0 and 1");
        }
    }
}
