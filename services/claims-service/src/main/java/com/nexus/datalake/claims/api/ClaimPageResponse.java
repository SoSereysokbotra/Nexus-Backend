package com.nexus.datalake.claims.api;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * One page of the Claims extraction API (spec §4.5).
 *
 * @param items      the claims, as the stored documents in relaxed Extended JSON
 *                   ({@code $oid}, {@code $date}, {@code $numberDecimal}), unchanged: the API
 *                   never flattens or cleans a claim, so Bronze stays faithful to the source
 * @param nextCursor cursor of the next page, or {@code null} on the last page
 * @param asOf       the read's upper bound: items changed after it may appear on a later run
 */
public record ClaimPageResponse(List<Map<String, Object>> items, String nextCursor, Instant asOf) {
}
