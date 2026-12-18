package com.nexus.datalake.dataapi.service;

import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import com.nexus.datalake.dataapi.cache.GoldCache;
import com.nexus.datalake.dataapi.domain.Exclusion;
import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.domain.FreshnessPolicy;
import com.nexus.datalake.dataapi.error.DataApiException;
import com.nexus.datalake.dataapi.repository.GoldRepository;
import com.nexus.datalake.dataapi.repository.GoldSnapshot;
import com.nexus.datalake.dataapi.repository.MetaRepository;
import com.nexus.datalake.dataapi.view.DatasetView;

import org.springframework.stereotype.Service;

/**
 * The Gold catalogue (contract A6): each dataset's meaning from {@link Catalogue}, and its state
 * from Iceberg (current snapshot, row count) and {@code platform_meta} (exclusions).
 */
@Service
public class DatasetService {

    public static final String ENDPOINT = "/v1/datasets";

    public static final String FRESH = "FRESH";

    public static final String STALE = "STALE";

    public static final String NEVER_PUBLISHED = "NEVER_PUBLISHED";

    record Loaded(Map<String, GoldSnapshot> snapshots, Map<String, Map<String, Long>> exclusions) {
    }

    /** The catalogue as served: its summaries, and whether they came from the fallback. */
    public record States(List<DatasetView.Summary> summaries, Freshness freshness) {
    }

    private final Catalogue catalogue;

    private final GoldRepository gold;

    private final MetaRepository meta;

    private final GoldSupport support;

    private final GoldCache cache;

    private final FreshnessPolicy policy;

    private final Clock clock;

    public DatasetService(Catalogue catalogue, GoldRepository gold, MetaRepository meta, GoldSupport support,
            GoldCache cache, FreshnessPolicy policy, Clock clock) {
        this.catalogue = catalogue;
        this.gold = gold;
        this.meta = meta;
        this.support = support;
        this.cache = cache;
        this.policy = policy;
        this.clock = clock;
    }

    public DatasetView.ListView list() {
        States states = states();
        return new DatasetView.ListView(states.freshness(), states.summaries());
    }

    public DatasetView get(String name) {
        Catalogue.Entry entry = this.catalogue.find(name)
                .orElseThrow(() -> DataApiException.notFound("DATASET_NOT_FOUND", "No Gold dataset named " + name + "."));
        DatasetView.Summary summary = states().summaries().stream()
                .filter(candidate -> candidate.name().equals(name))
                .findFirst()
                .orElseThrow();
        return new DatasetView(summary, entry.inputs(), entry.keyColumns(), entry.partitioning(), entry.columns());
    }

    /** Every dataset's summary, and the catalogue's freshness: that of the latest publish. */
    public States states() {
        GoldCache.Served<Loaded> served = this.cache.get(ENDPOINT, this.catalogue.names(), "catalogue",
                () -> new Loaded(this.gold.snapshots(this.catalogue.names()), this.meta.exclusions()));
        Loaded loaded = served.value();
        Instant now = this.clock.instant();
        List<DatasetView.Summary> summaries = this.catalogue.entries().stream()
                .map(entry -> summary(entry, loaded, served.fromFallback(), now))
                .toList();
        Freshness freshness = loaded.snapshots().values().stream()
                .max(Comparator.comparing(GoldSnapshot::committedAt))
                .map(GoldSupport::freshness)
                .map(latest -> this.policy.assess(latest, now, served.fromFallback()))
                .orElseGet(() -> Freshness.of(this.support.today(), null, null));
        return new States(summaries, freshness);
    }

    private DatasetView.Summary summary(Catalogue.Entry entry, Loaded loaded, boolean fromFallback, Instant now) {
        GoldSnapshot snapshot = loaded.snapshots().get(entry.name());
        String status;
        Freshness freshness;
        if (snapshot == null) {
            status = NEVER_PUBLISHED;
            freshness = Freshness.of(this.support.today(), null, null);
        }
        else {
            status = this.policy.isFresh(snapshot.committedAt(), now) ? FRESH : STALE;
            freshness = this.policy.assess(GoldSupport.freshness(snapshot), now, fromFallback);
        }
        List<Exclusion> exclusions = Exclusion.from(loaded.exclusions().getOrDefault(entry.name(), Map.of()));
        return new DatasetView.Summary(entry.name(), "lake.gold." + entry.name(), entry.question(),
                entry.datasetVersion(), entry.supersededBy(), entry.owner(), entry.grain(), entry.refresh(),
                snapshot == null ? null : snapshot.rowCount(), status, freshness, exclusions);
    }
}
