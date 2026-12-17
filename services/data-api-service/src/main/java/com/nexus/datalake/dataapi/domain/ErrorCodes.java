package com.nexus.datalake.dataapi.domain;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.jspecify.annotations.Nullable;

/**
 * A short code for a failed run, safe to show (contract {@code RunSummary.errorCode}). The
 * pipelines record {@code "<ExceptionName>: <message>"}; the code is the exception name in
 * UPPER_SNAKE case. The message itself stays in {@code RunDetail.error}.
 */
public final class ErrorCodes {

    /** The error the Gold DQ gate records (processing/gold/publications.py). */
    public static final String BLOCKED = "BLOCKED";

    public static final String UNKNOWN = "RUN_FAILED";

    private static final Pattern EXCEPTION = Pattern.compile("^([A-Za-z_][A-Za-z0-9_.]*)(?::|$)");

    private ErrorCodes() {
    }

    public static @Nullable String of(@Nullable String error) {
        if (error == null || error.isBlank()) {
            return null;
        }
        String text = error.strip();
        if (text.startsWith(BLOCKED)) {
            return BLOCKED;
        }
        Matcher matcher = EXCEPTION.matcher(text);
        if (!matcher.find()) {
            return UNKNOWN;
        }
        String name = matcher.group(1);
        name = name.substring(name.lastIndexOf('.') + 1);
        String snake = name.replaceAll("([A-Z]+)([A-Z][a-z])", "$1_$2").replaceAll("([a-z0-9])([A-Z])", "$1_$2");
        return snake.toUpperCase(Locale.ROOT);
    }
}
