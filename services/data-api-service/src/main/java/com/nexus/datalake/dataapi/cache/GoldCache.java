package com.nexus.datalake.dataapi.cache;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.nexus.datalake.dataapi.error.UnavailableException;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.dao.DataAccessException;

/**
 * Answers built from Gold, kept twice (spec §7.6 "Performance" and "Failure"):
 * <ul>
 * <li><b>fresh</b>, for {@code ttl}: served as is. A new Gold snapshot of one of the answer's
 * datasets evicts it sooner ({@link SnapshotWatcher}).</li>
 * <li><b>last good</b>, with no expiry: served, marked stale, only when Trino does not answer.
 * With no last good copy the answer is {@code 503}; never a partial answer.</li>
 * </ul>
 * Only {@link DataAccessException} falls back: a {@code 404} or {@code 400} is an answer, not a
 * failure, and is never cached.
 */
public class GoldCache {

    /** The datasets an answer was built from, and what was asked. */
    record Key(List<String> datasets, String query) {
    }

    /** A value and whether it came from the last good copy. */
    public record Served<T>(T value, boolean fromFallback) {
    }

    private static final Logger log = LoggerFactory.getLogger(GoldCache.class);

    /** Micrometer gauge, exported to Prometheus as {@code edl_data_api_cache_hit_ratio} (§12.1). */
    public static final String HIT_RATIO_METRIC = "edl.data.api.cache.hit.ratio";

    private final Cache<Key, Object> fresh;

    private final Cache<Key, Object> lastGood;

    private final @Nullable MeterRegistry registry;

    private final ConcurrentMap<String, LongAdder> hits = new ConcurrentHashMap<>();

    private final ConcurrentMap<String, LongAdder> misses = new ConcurrentHashMap<>();

    private final Set<String> registered = ConcurrentHashMap.newKeySet();

    public GoldCache(Duration ttl, int size) {
        this(ttl, size, null);
    }

    public GoldCache(Duration ttl, int size, @Nullable MeterRegistry registry) {
        this.fresh = Caffeine.newBuilder().expireAfterWrite(ttl).maximumSize(size).recordStats().build();
        this.lastGood = Caffeine.newBuilder().maximumSize(size).build();
        this.registry = registry;
    }

    @SuppressWarnings("unchecked")
    public <T> Served<T> get(List<String> datasets, String query, Supplier<T> loader) {
        return get("unknown", datasets, query, loader);
    }

    /**
     * Same lookup, attributed to an endpoint for the cache hit-ratio gauge (spec §12.1). A fresh hit
     * counts as a hit; a call that has to run the loader (even one that fails or falls back) is a miss.
     */
    @SuppressWarnings("unchecked")
    public <T> Served<T> get(String endpoint, List<String> datasets, String query, Supplier<T> loader) {
        register(endpoint);
        Key key = new Key(List.copyOf(datasets), query);
        Object hit = this.fresh.getIfPresent(key);
        if (hit != null) {
            this.hits.computeIfAbsent(endpoint, ignored -> new LongAdder()).increment();
            return new Served<>((T) hit, false);
        }
        this.misses.computeIfAbsent(endpoint, ignored -> new LongAdder()).increment();
        try {
            T value = loader.get();
            this.fresh.put(key, value);
            this.lastGood.put(key, value);
            return new Served<>(value, false);
        }
        catch (DataAccessException exception) {
            Object previous = this.lastGood.getIfPresent(key);
            if (previous == null) {
                throw new UnavailableException("The query engine", exception);
            }
            log.warn("Trino did not answer for {} {}; serving the last good copy: {}", datasets, query,
                    exception.getMostSpecificCause().getMessage());
            return new Served<>((T) previous, true);
        }
    }

    private void register(String endpoint) {
        MeterRegistry meterRegistry = this.registry;
        if (meterRegistry == null || !this.registered.add(endpoint)) {
            return;
        }
        Gauge.builder(HIT_RATIO_METRIC, this, cache -> cache.hitRatio(endpoint))
                .tag("endpoint", endpoint)
                .description("Share of fresh-cache lookups served without calling Trino")
                .register(meterRegistry);
    }

    /** Hits over hits plus misses for one endpoint; 0.0 when it has not been called yet. */
    public double hitRatio(String endpoint) {
        long endpointHits = this.hits.getOrDefault(endpoint, new LongAdder()).sum();
        long endpointMisses = this.misses.getOrDefault(endpoint, new LongAdder()).sum();
        long total = endpointHits + endpointMisses;
        return total == 0 ? 0.0 : (double) endpointHits / total;
    }

    /** Drops the fresh answers built from {@code dataset}; their last good copies stay. */
    public void evict(String dataset) {
        this.fresh.asMap().keySet().removeIf(key -> key.datasets().contains(dataset));
    }

    public long size() {
        return this.fresh.estimatedSize();
    }
}
