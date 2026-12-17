package com.nexus.datalake.dataapi.api;

import com.nexus.datalake.dataapi.domain.Freshness;

import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;

/** A {@code 200} with {@code Warning: stale} when the answer is stale (spec §7.6, contract). */
final class Answers {

    static final String STALE = "stale";

    private Answers() {
    }

    static <T> ResponseEntity<T> ok(T body, Freshness freshness) {
        ResponseEntity.BodyBuilder builder = ResponseEntity.ok();
        if (freshness.stale()) {
            builder.header(HttpHeaders.WARNING, STALE);
        }
        return builder.body(body);
    }
}
