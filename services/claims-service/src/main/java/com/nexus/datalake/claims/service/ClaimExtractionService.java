package com.nexus.datalake.claims.service;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import com.nexus.datalake.claims.domain.ClaimStore;
import org.bson.Document;
import tools.jackson.databind.ObjectMapper;

import org.springframework.stereotype.Service;

/**
 * Reads claims for the data platform (spec §4.5, ADR-021): keyset pages ordered by
 * {@code (updated_at, claim_id)}, from {@code updatedSince} onwards, with no upper bound so
 * one run cannot miss a claim that changes while it pages.
 *
 * <p>Items are the stored documents in relaxed Extended JSON, unchanged. Silver flattens and
 * validates them; the API does not.
 */
@Service
public class ClaimExtractionService {

    private final ClaimStore store;

    private final Clock clock;

    private final ObjectMapper objectMapper;

    public ClaimExtractionService(ClaimStore store, Clock clock, ObjectMapper objectMapper) {
        this.store = store;
        this.clock = clock;
        this.objectMapper = objectMapper;
    }

    /**
     * One page of claims.
     *
     * @param updatedSince only claims updated at or after this instant; {@code null} means
     *                     from the beginning of time (the extractor's first run)
     * @param cursor       the previous page's {@code nextCursor}, or {@code null}
     * @param limit        page size, 1..1000
     */
    public Page page(Instant updatedSince, String cursor, int limit) {
        ExtractionCursor after = cursor == null ? null : ExtractionCursor.decode(cursor);
        Instant asOf = Instant.now(this.clock);
        List<Document> rows = this.store.page(updatedSince == null ? Instant.EPOCH : updatedSince,
                after == null ? null : after.updatedAt(), after == null ? null : after.claimId(), limit);

        String nextCursor = null;
        if (rows.size() > limit) {
            // The store fetches one row more than the page: its presence means there is a next page.
            rows = rows.subList(0, limit);
            Document last = rows.get(limit - 1);
            nextCursor = ExtractionCursor.encode(last.getDate("updated_at").toInstant(), last.getString("claim_id"));
        }
        List<Map<String, Object>> items = rows.stream().map(this::asMap).toList();
        return new Page(items, nextCursor, asOf);
    }

    /** The stored document as a JSON object: relaxed Extended JSON keeps the BSON types. */
    @SuppressWarnings("unchecked")
    private Map<String, Object> asMap(Document document) {
        return (Map<String, Object>) this.objectMapper.readValue(document.toJson(), Map.class);
    }

    /** A page of claims and the cursor of the next one. */
    public record Page(List<Map<String, Object>> items, String nextCursor, Instant asOf) {
    }
}
