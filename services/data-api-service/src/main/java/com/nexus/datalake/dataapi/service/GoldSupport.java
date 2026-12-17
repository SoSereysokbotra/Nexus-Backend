package com.nexus.datalake.dataapi.service;

import java.time.Clock;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

import com.nexus.datalake.dataapi.domain.Exclusion;
import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.domain.FreshnessPolicy;
import com.nexus.datalake.dataapi.error.DataApiException;
import com.nexus.datalake.dataapi.repository.GoldRepository;
import com.nexus.datalake.dataapi.repository.GoldSnapshot;
import com.nexus.datalake.dataapi.repository.MetaRepository;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

/** What every Gold answer carries: its snapshot's freshness and what the build left out. */
@Component
public class GoldSupport {

    private final GoldRepository gold;

    private final MetaRepository meta;

    private final FreshnessPolicy policy;

    private final Clock clock;

    public GoldSupport(GoldRepository gold, MetaRepository meta, FreshnessPolicy policy, Clock clock) {
        this.gold = gold;
        this.meta = meta;
        this.policy = policy;
        this.clock = clock;
    }

    /** The dataset's current snapshot; {@code 503 NOT_PUBLISHED} if Gold never published it. */
    public GoldSnapshot snapshot(String dataset) {
        return this.gold.snapshot(dataset)
                .orElseThrow(() -> new DataApiException(HttpStatus.SERVICE_UNAVAILABLE, "about:blank",
                        "Not published", "gold." + dataset + " has not been published yet.", "NOT_PUBLISHED", null));
    }

    public static Freshness freshness(GoldSnapshot snapshot) {
        LocalDate asOf = snapshot.asOf() != null ? snapshot.asOf()
                : LocalDate.ofInstant(snapshot.committedAt(), ZoneOffset.UTC);
        return Freshness.of(asOf, snapshot.committedAt(), snapshot.snapshotId());
    }

    public List<Exclusion> exclusions(String dataset) {
        return Exclusion.from(this.meta.exclusions().getOrDefault(dataset, Map.of()));
    }

    /** The freshness to send: marked stale if served from the fallback or too old. */
    public Freshness assess(Freshness freshness, boolean fromFallback) {
        return this.policy.assess(freshness, this.clock.instant(), fromFallback);
    }

    public LocalDate today() {
        return LocalDate.now(this.clock);
    }
}
