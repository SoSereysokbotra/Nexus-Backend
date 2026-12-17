package com.nexus.datalake.dataapi.error;

import com.nexus.datalake.common.error.ApiException;

import org.jspecify.annotations.Nullable;

import org.springframework.http.HttpStatus;

/**
 * An expected failure, carrying what the contract's {@code Problem} adds to RFC 9457: a stable
 * {@code type}, the service's own {@code code} and, for a {@code 400}, the {@code field} at fault.
 */
public class DataApiException extends ApiException {

    private final String type;

    private final String code;

    private final @Nullable String field;

    public DataApiException(HttpStatus status, String type, String title, String detail, String code,
            @Nullable String field) {
        this(status, type, title, detail, code, field, null);
    }

    public DataApiException(HttpStatus status, String type, String title, String detail, String code,
            @Nullable String field, @Nullable Throwable cause) {
        super(status, title, detail, cause);
        this.type = type;
        this.code = code;
        this.field = field;
    }

    public static DataApiException notFound(String code, String detail) {
        return new DataApiException(HttpStatus.NOT_FOUND, "about:blank", "Not found", detail, code, null);
    }

    public static DataApiException notFound(String code, String detail, String field) {
        return new DataApiException(HttpStatus.NOT_FOUND, "about:blank", "Not found", detail, code, field);
    }

    public String getType() {
        return this.type;
    }

    public String getCode() {
        return this.code;
    }

    public @Nullable String getField() {
        return this.field;
    }
}
