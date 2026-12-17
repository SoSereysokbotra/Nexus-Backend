package com.nexus.datalake.dataapi.service;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import tools.jackson.databind.ObjectMapper;

import org.jspecify.annotations.Nullable;

import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;

/**
 * The Gold datasets, in the words of the Gold data dictionary: {@code catalogue/gold.json},
 * built from {@code docs/data-dictionary/gold.md} by {@code scripts/build_dataset_catalogue.py}
 * and checked in CI, so the two never drift apart (contract A6).
 */
@Component
public class Catalogue {

    public static final String RESOURCE = "catalogue/gold.json";

    public record Column(String name, String type, String description, boolean nullable, @Nullable String unit) {
    }

    public record Entry(String name, String question, int datasetVersion, boolean superseded,
            @Nullable String supersededBy, String owner, String grain, String refresh, List<String> inputs,
            List<String> keyColumns, @Nullable String partitioning, List<Column> columns) {
    }

    record File(String source, List<Entry> datasets) {
    }

    private final Map<String, Entry> entries = new LinkedHashMap<>();

    public Catalogue(ObjectMapper objectMapper) {
        try (InputStream input = new ClassPathResource(RESOURCE).getInputStream()) {
            for (Entry entry : objectMapper.readValue(input, File.class).datasets()) {
                this.entries.put(entry.name(), entry);
            }
        }
        catch (IOException exception) {
            throw new UncheckedIOException("Cannot read " + RESOURCE, exception);
        }
    }

    public List<Entry> entries() {
        return List.copyOf(this.entries.values());
    }

    public List<String> names() {
        return List.copyOf(this.entries.keySet());
    }

    public Optional<Entry> find(String name) {
        return Optional.ofNullable(this.entries.get(name));
    }
}
