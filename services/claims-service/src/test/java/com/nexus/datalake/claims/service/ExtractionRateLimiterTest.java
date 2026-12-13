package com.nexus.datalake.claims.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

import org.junit.jupiter.api.Test;

class ExtractionRateLimiterTest {

    /** A clock the test moves by hand. */
    private static final class MovableClock extends Clock {

        private Instant now = Instant.parse("2026-12-13T10:00:00Z");

        void advance(Duration by) {
            this.now = this.now.plus(by);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return this.now;
        }
    }

    private final MovableClock clock = new MovableClock();

    @Test
    void allowsTheBurstThenAsksToWait() {
        ExtractionRateLimiter limiter = new ExtractionRateLimiter(10, this.clock);

        for (int i = 0; i < 10; i++) {
            assertThat(limiter.acquire("key")).as("request %d", i + 1).isEqualTo(Duration.ZERO);
        }

        assertThat(limiter.acquire("key")).isEqualTo(Duration.ofMillis(100));
    }

    @Test
    void refillsWithTimeAndNeverAboveTheBurst() {
        ExtractionRateLimiter limiter = new ExtractionRateLimiter(2, this.clock);
        assertThat(limiter.acquire("key")).isEqualTo(Duration.ZERO);
        assertThat(limiter.acquire("key")).isEqualTo(Duration.ZERO);

        this.clock.advance(Duration.ofMillis(500));
        assertThat(limiter.acquire("key")).isEqualTo(Duration.ZERO); // one token back
        assertThat(limiter.acquire("key")).isEqualTo(Duration.ofMillis(500));

        this.clock.advance(Duration.ofSeconds(60)); // a long pause does not bank more than the burst
        assertThat(limiter.acquire("key")).isEqualTo(Duration.ZERO);
        assertThat(limiter.acquire("key")).isEqualTo(Duration.ZERO);
        assertThat(limiter.acquire("key")).isEqualTo(Duration.ofMillis(500));
    }

    @Test
    void oneKeyDoesNotSpendAnother() {
        ExtractionRateLimiter limiter = new ExtractionRateLimiter(1, this.clock);
        assertThat(limiter.acquire("extractor-a")).isEqualTo(Duration.ZERO);
        assertThat(limiter.acquire("extractor-b")).isEqualTo(Duration.ZERO);
        assertThat(limiter.acquire("extractor-a")).isEqualTo(Duration.ofSeconds(1));
    }

    @Test
    void cursorRoundTripsAndRefusesForeignValues() {
        Instant at = Instant.parse("2026-12-13T10:00:00.123Z");
        String encoded = ExtractionCursor.encode(at, "CLM-2026-004512");

        ExtractionCursor decoded = ExtractionCursor.decode(encoded);
        assertThat(decoded.updatedAt()).isEqualTo(at);
        assertThat(decoded.claimId()).isEqualTo("CLM-2026-004512");
        assertThat(encoded).doesNotContain("CLM").as("the cursor is opaque to clients");

        org.assertj.core.api.Assertions.assertThatThrownBy(() -> ExtractionCursor.decode("not-a-cursor"))
                .isInstanceOf(ExtractionCursor.InvalidExtractionCursorException.class)
                .hasMessageContaining("is not a cursor this API returned");
    }
}
