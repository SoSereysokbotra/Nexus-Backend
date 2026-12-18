package com.nexus.datalake.dataapi.cache;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import com.nexus.datalake.dataapi.error.DataApiException;
import com.nexus.datalake.dataapi.error.UnavailableException;
import com.nexus.datalake.dataapi.repository.GoldRepository;
import com.nexus.datalake.dataapi.repository.GoldSnapshot;
import com.nexus.datalake.dataapi.service.Catalogue;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import org.springframework.dao.QueryTimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class GoldCacheTest {

    @Test
    void anAnswerIsBuiltOnceUntilItsDatasetIsEvicted() {
        GoldCache cache = new GoldCache(Duration.ofHours(1), 10);
        AtomicInteger loads = new AtomicInteger();
        cache.get(List.of("a", "b"), "q", loads::incrementAndGet);
        assertThat(cache.get(List.of("a", "b"), "q", loads::incrementAndGet).value()).isEqualTo(1);
        cache.evict("c");
        assertThat(cache.size()).isEqualTo(1);
        cache.evict("b");
        assertThat(cache.get(List.of("a", "b"), "q", loads::incrementAndGet).value()).isEqualTo(2);
    }

    @Test
    void aFailureServesTheLastGoodCopyOrIs503() {
        GoldCache cache = new GoldCache(Duration.ofHours(1), 10);
        assertThatThrownBy(() -> cache.get(List.of("a"), "q", () -> {
            throw new QueryTimeoutException("down");
        })).isInstanceOf(UnavailableException.class);
        cache.get(List.of("a"), "q", () -> "first");
        cache.evict("a");
        GoldCache.Served<String> served = cache.get(List.of("a"), "q", () -> {
            throw new QueryTimeoutException("down");
        });
        assertThat(served).isEqualTo(new GoldCache.Served<>("first", true));
    }

    @Test
    void anAnswerThatIsAnErrorIsNotCachedOrReplaced() {
        GoldCache cache = new GoldCache(Duration.ofHours(1), 10);
        assertThatThrownBy(() -> cache.get(List.of("a"), "q", () -> {
            throw DataApiException.notFound("X", "missing");
        })).isInstanceOf(DataApiException.class).isNotInstanceOf(UnavailableException.class);
        assertThat(cache.size()).isZero();
    }

    @Test
    void theHitRatioGaugeIsPerEndpoint() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        GoldCache cache = new GoldCache(Duration.ofHours(1), 10, registry);
        cache.get("/v1/a", List.of("a"), "q", () -> "first");
        cache.get("/v1/a", List.of("a"), "q", () -> "second");
        assertThat(cache.hitRatio("/v1/a")).isEqualTo(0.5);
        assertThat(registry.get(GoldCache.HIT_RATIO_METRIC).tag("endpoint", "/v1/a").gauge().value())
                .isEqualTo(0.5);
        assertThat(registry.find(GoldCache.HIT_RATIO_METRIC).tag("endpoint", "/v1/b").gauge()).isNull();
    }

    @Test
    void theWatcherEvictsOnTheFirstPollAndOnEveryNewSnapshot() {
        GoldRepository gold = mock(GoldRepository.class);
        Catalogue catalogue = new Catalogue(JsonMapper.builder().build());
        GoldCache cache = new GoldCache(Duration.ofHours(1), 10);
        SnapshotWatcher watcher = new SnapshotWatcher(gold, catalogue, cache, event -> { });
        GoldSnapshot first = new GoldSnapshot("customer_360", "1", Instant.EPOCH, LocalDate.EPOCH, 1L);
        when(gold.snapshots(anyCollection())).thenReturn(Map.of("customer_360", first));

        cache.get(List.of("customer_360"), "q", () -> "old");
        watcher.poll();
        assertThat(cache.size()).isZero();

        cache.get(List.of("customer_360"), "q", () -> "cached");
        watcher.poll();
        assertThat(cache.size()).isEqualTo(1);

        when(gold.snapshots(anyCollection())).thenReturn(Map.of("customer_360",
                new GoldSnapshot("customer_360", "2", Instant.EPOCH, LocalDate.EPOCH, 1L)));
        watcher.poll();
        assertThat(cache.size()).isZero();

        when(gold.snapshots(anyCollection())).thenThrow(new QueryTimeoutException("down"));
        cache.get(List.of("customer_360"), "q", () -> "kept");
        watcher.poll();
        assertThat(cache.size()).isEqualTo(1);
    }

    @Test
    void theWatcherAnnouncesTrinoWhenItFirstAnswersAndWhenItComesBack() {
        GoldRepository gold = mock(GoldRepository.class);
        Catalogue catalogue = new Catalogue(JsonMapper.builder().build());
        List<Object> events = new ArrayList<>();
        SnapshotWatcher watcher = new SnapshotWatcher(gold, catalogue, new GoldCache(Duration.ofHours(1), 10), events::add);

        when(gold.snapshots(anyCollection())).thenThrow(new QueryTimeoutException("starting"));
        watcher.poll();
        watcher.retryWhileUnreachable();
        assertThat(events).isEmpty();
        verify(gold, times(2)).snapshots(anyCollection());

        reset(gold);
        when(gold.snapshots(anyCollection())).thenReturn(Map.of());
        watcher.retryWhileUnreachable();
        assertThat(events).containsExactly(new TrinoAvailableEvent());

        watcher.poll();
        watcher.retryWhileUnreachable();
        assertThat(events).hasSize(1);
        verify(gold, times(2)).snapshots(anyCollection());

        when(gold.snapshots(anyCollection())).thenThrow(new QueryTimeoutException("down"));
        watcher.poll();
        reset(gold);
        when(gold.snapshots(anyCollection())).thenReturn(Map.of());
        watcher.retryWhileUnreachable();
        assertThat(events).hasSize(2);
    }
}
