package com.nexus.datalake.dataapi.cache;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import com.nexus.datalake.dataapi.repository.GoldRepository;
import com.nexus.datalake.dataapi.repository.GoldSnapshot;
import com.nexus.datalake.dataapi.service.Catalogue;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.dao.DataAccessException;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Evicts a dataset's cached answers when Gold publishes a new snapshot of it (spec §7.6
 * "Performance"): every minute it reads each table's current snapshot id, one query for all.
 * While Trino is down it does nothing; the cache keeps serving.
 */
@Component
public class SnapshotWatcher {

    private static final Logger log = LoggerFactory.getLogger(SnapshotWatcher.class);

    private final GoldRepository gold;

    private final Catalogue catalogue;

    private final GoldCache cache;

    private final Map<String, String> seen = new HashMap<>();

    public SnapshotWatcher(GoldRepository gold, Catalogue catalogue, GoldCache cache) {
        this.gold = gold;
        this.catalogue = catalogue;
        this.cache = cache;
    }

    @Scheduled(fixedDelayString = "${nexus.data-api.snapshot-poll-interval:PT1M}",
            initialDelayString = "${nexus.data-api.snapshot-poll-interval:PT1M}")
    public void poll() {
        Map<String, GoldSnapshot> current;
        try {
            current = this.gold.snapshots(this.catalogue.names());
        }
        catch (DataAccessException exception) {
            log.debug("Snapshot poll skipped, Trino did not answer: {}", exception.getMostSpecificCause().getMessage());
            return;
        }
        check(current);
    }

    /**
     * Evicts each dataset whose snapshot changed since the last poll, a first publish included.
     * The first poll evicts every dataset: answers cached before it may predate a publish.
     */
    synchronized void check(Map<String, GoldSnapshot> current) {
        for (String dataset : this.catalogue.names()) {
            GoldSnapshot snapshot = current.get(dataset);
            String id = snapshot == null ? null : snapshot.snapshotId();
            if (!this.seen.containsKey(dataset) || !Objects.equals(this.seen.get(dataset), id)) {
                log.info("gold.{} is at snapshot {}; evicting its cached answers", dataset, id);
                this.cache.evict(dataset);
            }
            this.seen.put(dataset, id);
        }
    }
}
