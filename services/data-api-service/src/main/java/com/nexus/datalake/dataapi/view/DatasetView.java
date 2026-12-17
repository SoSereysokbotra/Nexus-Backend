package com.nexus.datalake.dataapi.view;

import java.util.List;

import com.fasterxml.jackson.annotation.JsonUnwrapped;
import com.nexus.datalake.dataapi.domain.Exclusion;
import com.nexus.datalake.dataapi.domain.Freshness;
import com.nexus.datalake.dataapi.service.Catalogue;

import org.jspecify.annotations.Nullable;

/** Contract {@code Dataset}: a {@link Summary} with its inputs, keys and columns (A6). */
public record DatasetView(@JsonUnwrapped Summary summary, List<String> inputs, List<String> keyColumns,
        @Nullable String partitioning, List<Catalogue.Column> columns) {

    /** Contract {@code DatasetSummary}. {@code supersededBy} names the version to read instead. */
    public record Summary(String name, String qualifiedName, String question, int datasetVersion,
            @Nullable String supersededBy, String owner, String grain, String refresh, @Nullable Long rowCount,
            String status, Freshness freshness, List<Exclusion> exclusions) {
    }

    /** Contract {@code DatasetList}. */
    public record ListView(Freshness freshness, List<Summary> items) {
    }
}
