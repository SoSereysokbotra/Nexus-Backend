package com.nexus.datalake.dataapi.error;

import org.springframework.http.HttpStatus;

/** A query parameter is wrong: {@code 400}, naming the parameter (contract {@code BadRequest}). */
public class BadFilterException extends DataApiException {

    public static final String TYPE = "https://nexus/problems/bad-filter";

    public BadFilterException(String field, String detail) {
        super(HttpStatus.BAD_REQUEST, TYPE, "Invalid filter", detail, "BAD_FILTER", field);
    }
}
