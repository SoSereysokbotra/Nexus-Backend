package com.nexus.datalake.policy.service;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import com.nexus.datalake.policy.domain.OutboxEventRepository;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxCleanupJobTest {

    @Test
    void purgesRowsOlderThan24Hours() {
        OutboxEventRepository repository = mock(OutboxEventRepository.class);
        Clock clock = Clock.fixed(Instant.parse("2026-12-15T12:00:00Z"), ZoneOffset.UTC);
        Instant expectedCutoff = Instant.parse("2026-12-14T12:00:00Z");
        when(repository.deleteOlderThan(expectedCutoff)).thenReturn(3);

        OutboxCleanupJob job = new OutboxCleanupJob(repository, clock);
        assertThat(job.purgeExpired()).isEqualTo(3);
        verify(repository).deleteOlderThan(expectedCutoff);
    }
}
