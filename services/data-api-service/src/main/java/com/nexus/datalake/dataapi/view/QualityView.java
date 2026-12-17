package com.nexus.datalake.dataapi.view;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import com.nexus.datalake.dataapi.domain.Freshness;

import org.jspecify.annotations.Nullable;

/** Contract {@code QualityReport} and {@code RuleResult}. */
public record QualityView(Freshness freshness, List<Rule> rules, Quarantine quarantine, Gate gate) {

    public record Rule(String ruleId, String entity, String sourceSystem, String severity, @Nullable String check,
            long passedCount, long failedCount, Instant checkedAt, @Nullable String runId,
            @Nullable Double failureRate) {
    }

    public record Quarantine(long open, Map<String, Long> byStatus) {
    }

    public record Gate(double threshold, List<GateEntity> entities) {
    }

    public record GateEntity(String entity, @Nullable Double errorRate, boolean blocked) {
    }
}
