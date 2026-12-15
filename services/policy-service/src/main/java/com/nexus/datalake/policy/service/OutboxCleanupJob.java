package com.nexus.datalake.policy.service;

import java.time.Clock;
import java.time.Duration;

import com.nexus.datalake.policy.domain.OutboxEventRepository;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Removes outbox rows older than 24 h (spec §4.3). Debezium captures outbox inserts from the
 * PostgreSQL WAL, so old rows only consume disk.
 */
@Component
@ConditionalOnProperty(name = "nexus.outbox.cleanup-enabled", havingValue = "true", matchIfMissing = true)
public class OutboxCleanupJob {

    static final Duration RETENTION = Duration.ofHours(24);

    private final OutboxEventRepository repository;

    private final Clock clock;

    public OutboxCleanupJob(OutboxEventRepository repository, Clock clock) {
        this.repository = repository;
        this.clock = clock;
    }

    @Scheduled(fixedDelayString = "${nexus.outbox.cleanup-interval-ms:3600000}")
    @Transactional
    public int purgeExpired() {
        return this.repository.deleteOlderThan(this.clock.instant().minus(RETENTION));
    }
}
