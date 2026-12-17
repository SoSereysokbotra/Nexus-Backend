package com.nexus.datalake.dataapi.cache;

import java.time.Duration;
import java.util.List;
import java.util.function.Supplier;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.nexus.datalake.dataapi.error.UnavailableException;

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

    private final Cache<Key, Object> fresh;

    private final Cache<Key, Object> lastGood;

    public GoldCache(Duration ttl, int size) {
        this.fresh = Caffeine.newBuilder().expireAfterWrite(ttl).maximumSize(size).recordStats().build();
        this.lastGood = Caffeine.newBuilder().maximumSize(size).build();
    }

    @SuppressWarnings("unchecked")
    public <T> Served<T> get(List<String> datasets, String query, Supplier<T> loader) {
        Key key = new Key(List.copyOf(datasets), query);
        Object hit = this.fresh.getIfPresent(key);
        if (hit != null) {
            return new Served<>((T) hit, false);
        }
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

    /** Drops the fresh answers built from {@code dataset}; their last good copies stay. */
    public void evict(String dataset) {
        this.fresh.asMap().keySet().removeIf(key -> key.datasets().contains(dataset));
    }

    public long size() {
        return this.fresh.estimatedSize();
    }
}
