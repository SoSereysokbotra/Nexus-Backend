package com.nexus.datalake.claims.service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Token bucket for the extraction API (spec §4.5): at most {@code rate} requests per second
 * per API key, so one extractor cannot starve the writes the simulator makes.
 *
 * <p>The bucket holds one second of requests, so a short burst is allowed and the average
 * rate is what the limit describes. State lives in memory: a restart resets the buckets,
 * which is safe because a client that retries a 429 loses nothing but time.
 */
@Component
public class ExtractionRateLimiter {

    private final double requestsPerSecond;

    private final Clock clock;

    private final Map<String, Bucket> buckets = new HashMap<>();

    public ExtractionRateLimiter(@Value("${nexus.claims.rate-limit-per-second:10}") double requestsPerSecond,
            Clock clock) {
        if (requestsPerSecond <= 0) {
            throw new IllegalArgumentException("rate limit must be > 0, not " + requestsPerSecond);
        }
        this.requestsPerSecond = requestsPerSecond;
        this.clock = clock;
    }

    /**
     * Takes one request from {@code key}'s bucket.
     *
     * @return {@link Duration#ZERO} when the request may proceed, otherwise how long the caller
     *         must wait before it will fit (the {@code Retry-After} value)
     */
    public synchronized Duration acquire(String key) {
        Instant now = Instant.now(this.clock);
        Bucket bucket = this.buckets.computeIfAbsent(key, ignored -> new Bucket(this.requestsPerSecond, now));
        bucket.refill(now, this.requestsPerSecond);
        if (bucket.tokens >= 1.0) {
            bucket.tokens -= 1.0;
            return Duration.ZERO;
        }
        double seconds = (1.0 - bucket.tokens) / this.requestsPerSecond;
        return Duration.ofMillis(Math.max(1L, (long) Math.ceil(seconds * 1000)));
    }

    private static final class Bucket {

        private double tokens;

        private Instant refilledAt;

        Bucket(double capacity, Instant now) {
            this.tokens = capacity;
            this.refilledAt = now;
        }

        void refill(Instant now, double perSecond) {
            long elapsed = Duration.between(this.refilledAt, now).toMillis();
            if (elapsed <= 0) {
                return;
            }
            this.tokens = Math.min(perSecond, this.tokens + (elapsed * perSecond) / 1000.0);
            this.refilledAt = now;
        }
    }
}
