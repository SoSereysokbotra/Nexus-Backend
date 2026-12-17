package com.nexus.datalake.dataapi.domain;

import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.List;

import com.nexus.datalake.dataapi.error.BadFilterException;

import org.jspecify.annotations.Nullable;

/**
 * Parses query parameters, so a wrong one is a {@code 400} that names it (contract
 * {@code Problem.field}) rather than a generic type error.
 */
public final class Filters {

    public static final List<String> POLICY_TYPES = List.of("AUTO", "HOME", "HEALTH", "LIFE", "TRAVEL");

    public static final List<String> AGING_BUCKETS = List.of("1-30", "31-60", "61-90", "90+");

    public static final List<String> RUN_KINDS = List.of("BRONZE_BATCH", "SILVER");

    public static final List<String> RUN_STATUSES = List.of("RUNNING", "COMMITTED", "FAILED");

    public static final List<String> SEVERITIES = List.of("error", "warn");

    private Filters() {
    }

    /** The value if it is one of {@code allowed} (exact spelling), null if absent. */
    public static @Nullable String oneOf(@Nullable String raw, List<String> allowed, String field) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        if (!allowed.contains(raw)) {
            throw new BadFilterException(field, field + " must be one of " + String.join(", ", allowed) + ".");
        }
        return raw;
    }

    public static @Nullable LocalDate date(@Nullable String raw, String field) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return LocalDate.parse(raw.strip());
        }
        catch (DateTimeParseException exception) {
            throw new BadFilterException(field, field + " must be a date, as YYYY-MM-DD.");
        }
    }

    /** A month, given as its first day. */
    public static @Nullable LocalDate month(@Nullable String raw, String field) {
        LocalDate day = date(raw, field);
        if (day != null && day.getDayOfMonth() != 1) {
            throw new BadFilterException(field, field + " must be the first day of a month.");
        }
        return day;
    }

    public static @Nullable Instant instant(@Nullable String raw, String field) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            return OffsetDateTime.parse(raw.strip()).toInstant();
        }
        catch (DateTimeParseException exception) {
            throw new BadFilterException(field, field + " must be a date-time with a zone, as 2026-12-16T00:00:00Z.");
        }
    }

    /** Rejects a range whose end comes before its start, naming the end. */
    public static <T extends Comparable<? super T>> void ordered(@Nullable T from, @Nullable T to, String toField) {
        if (from != null && to != null && to.compareTo(from) < 0) {
            throw new BadFilterException(toField, toField + " must not be before from.");
        }
    }
}
