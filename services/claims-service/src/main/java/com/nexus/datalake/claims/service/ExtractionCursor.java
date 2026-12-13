package com.nexus.datalake.claims.service;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;

import com.nexus.datalake.common.error.ApiException;

import org.springframework.http.HttpStatus;

/**
 * The opaque cursor of the extraction API (spec §4.5): the {@code (updatedAt, claimId)} of the
 * last item of a page, base64url-encoded. Keyset paging uses it instead of an offset, so pages
 * stay stable while claims change.
 *
 * <p>Clients must treat it as opaque and pass it back unchanged. Its contents are an
 * implementation detail; only this class may read it.
 */
record ExtractionCursor(Instant updatedAt, String claimId) {

    static String encode(Instant updatedAt, String claimId) {
        String raw = updatedAt.toEpochMilli() + "|" + claimId;
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    /**
     * @throws InvalidExtractionCursorException when the cursor was not produced by {@link #encode}
     */
    static ExtractionCursor decode(String cursor) {
        try {
            String raw = new String(Base64.getUrlDecoder().decode(cursor), StandardCharsets.UTF_8);
            int split = raw.indexOf('|');
            if (split <= 0 || split == raw.length() - 1) {
                throw new IllegalArgumentException("no instant and claim id");
            }
            return new ExtractionCursor(Instant.ofEpochMilli(Long.parseLong(raw.substring(0, split))),
                    raw.substring(split + 1));
        }
        catch (IllegalArgumentException invalid) {
            throw new InvalidExtractionCursorException(cursor, invalid);
        }
    }

    /** The cursor is not one this API produced. Maps to 400. */
    static final class InvalidExtractionCursorException extends ApiException {

        InvalidExtractionCursorException(String cursor, Throwable cause) {
            super(HttpStatus.BAD_REQUEST, "Invalid request",
                    "cursor " + cursor + " is not a cursor this API returned; start again without one", cause);
        }
    }
}
