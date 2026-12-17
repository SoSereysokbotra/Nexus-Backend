package com.nexus.datalake.dataapi.error;

import org.jspecify.annotations.Nullable;

import org.springframework.http.HttpStatus;

/**
 * A store the answer needs did not answer, and there is no earlier answer to serve:
 * {@code 503}, never a partial answer (spec §7.6 "Failure").
 */
public class UnavailableException extends DataApiException {

    public static final String TYPE = "https://nexus/problems/unavailable";

    public UnavailableException(String store, @Nullable Throwable cause) {
        super(HttpStatus.SERVICE_UNAVAILABLE, TYPE, "Service unavailable",
                store + " is not answering right now. Try again in a minute.", "UPSTREAM_UNAVAILABLE", null,
                cause);
    }
}
