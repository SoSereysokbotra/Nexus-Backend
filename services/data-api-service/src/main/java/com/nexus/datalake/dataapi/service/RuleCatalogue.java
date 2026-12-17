package com.nexus.datalake.dataapi.service;

import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import com.nexus.datalake.dataapi.config.DataApiProperties;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.Yaml;

import org.springframework.stereotype.Component;

/**
 * Each DQ rule's check type ({@code not_null}, {@code regex}, ...), read once from the rule
 * files ({@code data-quality/rules/*.yaml}, §8.1): {@code dq_results} records the rule id only.
 */
@Component
public class RuleCatalogue {

    private static final Logger log = LoggerFactory.getLogger(RuleCatalogue.class);

    private final Map<String, String> checks = new HashMap<>();

    public RuleCatalogue(DataApiProperties properties) {
        Path directory = Path.of(properties.rulesDirectory());
        if (!Files.isDirectory(directory)) {
            throw new IllegalStateException("DQ rules directory not found: " + directory.toAbsolutePath()
                    + " (nexus.data-api.rules-directory)");
        }
        try (Stream<Path> files = Files.list(directory)) {
            for (Path file : files.filter(path -> path.toString().endsWith(".yaml")).sorted().toList()) {
                read(file);
            }
        }
        catch (IOException exception) {
            throw new UncheckedIOException(exception);
        }
        log.info("Read {} DQ rules from {}", this.checks.size(), directory);
    }

    private void read(Path file) throws IOException {
        try (Reader reader = Files.newBufferedReader(file)) {
            Object document = new Yaml().load(reader);
            if (document instanceof List<?> rules) {
                for (Object rule : rules) {
                    if (rule instanceof Map<?, ?> fields && fields.get("id") != null && fields.get("check") != null) {
                        this.checks.put(String.valueOf(fields.get("id")), String.valueOf(fields.get("check")));
                    }
                }
            }
        }
    }

    /** The rule's check type; null for a rule no file declares any more. */
    public @Nullable String check(String ruleId) {
        return this.checks.get(ruleId);
    }
}
