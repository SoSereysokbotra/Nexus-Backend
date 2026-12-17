package com.nexus.datalake.dataapi.domain;

import java.util.Set;

import com.nexus.datalake.dataapi.error.BadFilterException;

import org.jspecify.annotations.Nullable;

/** A {@code <field>:<asc|desc>} sort, checked against the fields an endpoint allows. */
public record SortOrder(String field, boolean ascending) {

    public static SortOrder parse(@Nullable String raw, Set<String> fields, String fallback) {
        String value = raw == null || raw.isBlank() ? fallback : raw.strip();
        String[] parts = value.split(":", -1);
        if (parts.length != 2 || !fields.contains(parts[0])
                || !(parts[1].equals("asc") || parts[1].equals("desc"))) {
            throw new BadFilterException("sort",
                    "sort must be <field>:<asc|desc> with field one of " + String.join(", ", fields.stream().sorted().toList()) + ".");
        }
        return new SortOrder(parts[0], parts[1].equals("asc"));
    }

    public String direction() {
        return this.ascending ? "ASC" : "DESC";
    }

    /** The sort as the answer echoes it ({@code appliedSort}). */
    public String applied() {
        return this.field + ":" + (this.ascending ? "asc" : "desc");
    }
}
