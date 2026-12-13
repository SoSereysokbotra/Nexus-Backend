package com.nexus.datalake.claims.domain;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.List;
import java.util.Optional;

import org.bson.Document;

import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.FindAndModifyOptions;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;

import static org.springframework.data.mongodb.core.query.Criteria.where;
import static org.springframework.data.mongodb.core.query.Query.query;

/**
 * Data access for claims. MongoDB has no triggers, so this class maintains
 * {@code updated_at} on every write (§4.1, §5.1).
 *
 * <p>Status changes are single atomic {@code findAndModify} calls, conditional on the status
 * the caller saw: if another request changed it in between, nothing is written and the
 * caller gets empty. That gives the same "exactly one wins" guarantee as the row locks in
 * the PostgreSQL services, without adding a version field to the documents.
 */
@Component
public class ClaimStore {

    static final String COUNTERS = "counters";

    private final MongoTemplate mongo;

    public ClaimStore(MongoTemplate mongo) {
        this.mongo = mongo;
    }

    public Claim insert(Claim claim) {
        return this.mongo.insert(claim);
    }

    public Optional<Claim> findByClaimId(String claimId) {
        return Optional.ofNullable(this.mongo.findOne(query(where("claim_id").is(claimId)), Claim.class));
    }

    /**
     * Next number of the per-year sequence behind {@code CLM-<year>-<number>}, from an atomic
     * upsert-and-increment on a {@code counters} document.
     */
    public long nextClaimNumber(Instant now) {
        int year = now.atZone(ZoneOffset.UTC).getYear();
        Document counter = this.mongo.findAndModify(query(where("_id").is("claim_id:" + year)),
                new Update().inc("seq", 1L), FindAndModifyOptions.options().upsert(true).returnNew(true),
                Document.class, COUNTERS);
        return ((Number) counter.get("seq")).longValue();
    }

    /**
     * A keyset page of claims for the extraction API (§4.5): ordered by
     * {@code (updated_at, claim_id)}, claims updated at or after {@code since}, and — when
     * {@code afterUpdatedAt} is given — strictly after the last item of the previous page.
     *
     * <p>The comparison is a compound {@code (updated_at, claim_id) > (at, id)} rather than an
     * offset, so a claim inserted or changed mid-paging cannot hide or repeat another one.
     *
     * @return at most {@code limit + 1} documents, so the caller can tell whether a next page
     *         exists without a second query
     */
    public List<Document> page(Instant since, Instant afterUpdatedAt, String afterClaimId, int limit) {
        Criteria criteria = where("updated_at").gte(Date.from(since));
        if (afterUpdatedAt != null) {
            criteria = new Criteria().andOperator(criteria, new Criteria().orOperator(
                    where("updated_at").gt(Date.from(afterUpdatedAt)),
                    where("updated_at").is(Date.from(afterUpdatedAt)).and("claim_id").gt(afterClaimId)));
        }
        Query page = query(criteria)
                .with(Sort.by(Sort.Order.asc("updated_at"), Sort.Order.asc("claim_id")))
                .limit(limit + 1);
        return this.mongo.find(page, Document.class, "claims");
    }

    /**
     * Moves the claim from {@code from} to {@code to} if, and only if, it is still in
     * {@code from}; appends to {@code status_history} and sets {@code updated_at}.
     * {@code extra} carries the transition's own fields (adjuster, approved amount).
     *
     * @return the updated claim, or empty if the claim was not in {@code from} any more
     */
    public Optional<Claim> transition(String claimId, ClaimStatus from, ClaimStatus to, Instant at, Update extra) {
        Update update = extra
                .set("status", to.name())
                .set("updated_at", Date.from(at))
                .push("status_history", new Document("status", to.name()).append("at", Date.from(at)));
        return Optional.ofNullable(this.mongo.findAndModify(
                query(where("claim_id").is(claimId).and("status").is(from.name())), update,
                FindAndModifyOptions.options().returnNew(true), Claim.class));
    }
}
