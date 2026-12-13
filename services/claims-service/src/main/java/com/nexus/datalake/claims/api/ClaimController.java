package com.nexus.datalake.claims.api;

import java.net.URI;
import java.time.Instant;
import java.time.format.DateTimeParseException;

import jakarta.validation.Valid;

import com.nexus.datalake.claims.domain.Claim;
import com.nexus.datalake.claims.domain.Claim.Adjuster;
import com.nexus.datalake.claims.service.ClaimExtractionService;
import com.nexus.datalake.claims.service.ClaimService;
import com.nexus.datalake.common.error.ApiException;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

/**
 * Claims API v1 (spec §4.5, §4.7). The write endpoints require the {@code simulator} API key; a
 * transition the lifecycle does not allow is 409, and approving more than was claimed or filing
 * a future incident is 422.
 *
 * <p>{@code GET /v1/claims} is the extraction API of M2 and takes the {@code extractor} key. The
 * two are different endpoints even though they share a path: the collection is read-only for the
 * platform, and only the simulator writes.
 */
@RestController
@RequestMapping("/v1/claims")
public class ClaimController {

    /** Page size bounds of the extraction API (§4.5). */
    static final int MIN_PAGE = 1;

    static final int MAX_PAGE = 1000;

    private final ClaimService service;

    private final ClaimExtractionService extraction;

    public ClaimController(ClaimService service, ClaimExtractionService extraction) {
        this.service = service;
        this.extraction = extraction;
    }

    /**
     * The extraction API (§4.5): keyset pages ordered by {@code (updatedAt, claimId)}.
     *
     * @param updatedSince ISO-8601 instant; omit it for the first run, which reads all history
     * @param limit        page size, 1..1000 (default 500)
     * @param cursor       {@code nextCursor} of the previous page
     */
    @GetMapping
    public ClaimPageResponse extract(@RequestParam(required = false) String updatedSince,
            @RequestParam(defaultValue = "500") int limit,
            @RequestParam(required = false) String cursor) {
        if (limit < MIN_PAGE || limit > MAX_PAGE) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "Invalid request",
                    "limit must be between " + MIN_PAGE + " and " + MAX_PAGE + ", not " + limit);
        }
        ClaimExtractionService.Page page = this.extraction.page(instant(updatedSince), cursor, limit);
        return new ClaimPageResponse(page.items(), page.nextCursor(), page.asOf());
    }

    private static Instant instant(String updatedSince) {
        if (updatedSince == null) {
            return null;
        }
        try {
            return Instant.parse(updatedSince);
        }
        catch (DateTimeParseException invalid) {
            throw new ApiException(HttpStatus.BAD_REQUEST, "Invalid request",
                    "updatedSince must be an ISO-8601 instant with a time zone, e.g. 2026-12-11T00:00:00Z",
                    invalid);
        }
    }

    @PostMapping
    public ResponseEntity<ClaimResponse> file(@Valid @RequestBody FileClaimRequest request) {
        Claim claim = this.service.file(request.toNewClaim());
        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{id}")
                .buildAndExpand(claim.claimId())
                .toUri();
        return ResponseEntity.created(location).body(ClaimResponse.from(claim));
    }

    @GetMapping("/{claimId}")
    public ClaimResponse get(@PathVariable String claimId) {
        return ClaimResponse.from(this.service.get(claimId));
    }

    @PostMapping("/{claimId}/review")
    public ClaimResponse review(@PathVariable String claimId, @Valid @RequestBody ReviewClaimRequest request) {
        return ClaimResponse.from(this.service.review(claimId,
                new Adjuster(request.adjusterId(), request.adjusterName())));
    }

    @PostMapping("/{claimId}/approve")
    public ClaimResponse approve(@PathVariable String claimId, @Valid @RequestBody ApproveClaimRequest request) {
        return ClaimResponse.from(this.service.approve(claimId, request.approvedAmount()));
    }

    @PostMapping("/{claimId}/reject")
    public ClaimResponse reject(@PathVariable String claimId) {
        return ClaimResponse.from(this.service.reject(claimId));
    }

    @PostMapping("/{claimId}/pay")
    public ClaimResponse pay(@PathVariable String claimId) {
        return ClaimResponse.from(this.service.pay(claimId));
    }
}
