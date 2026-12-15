-- policy_db v2 schema: transactional outbox for policy domain events (spec §4.3, §5.2, ADR-020).
-- Applied by Flyway as policy_owner; policy_app gets INSERT/SELECT/DELETE via 01-roles.sh default
-- privileges. Debezium reads INSERTs from the WAL and OutboxCleanupJob removes rows older than 24 h.

CREATE TABLE outbox (
    id              UUID          PRIMARY KEY,
    aggregate_type  VARCHAR(50)   NOT NULL,
    aggregate_id    VARCHAR(50)   NOT NULL,
    event_type      VARCHAR(50)   NOT NULL,
    event_version   INT           NOT NULL,
    payload         JSONB         NOT NULL,
    occurred_at     TIMESTAMPTZ   NOT NULL DEFAULT now()
);

COMMENT ON TABLE outbox IS 'Transactional outbox for policy domain events (ADR-020)';
COMMENT ON COLUMN outbox.aggregate_type IS 'Event router target; Policy routes to nexus.policy.events';
COMMENT ON COLUMN outbox.aggregate_id IS 'policy_id as string; becomes Kafka message key for per-policy ordering';
COMMENT ON COLUMN outbox.event_type IS 'PolicyCreated, PolicyActivated, PolicyLapsed, PolicyCancelled, PolicyExpired, PremiumChanged';
COMMENT ON COLUMN outbox.event_version IS 'Payload schema version (spec §11)';
COMMENT ON COLUMN outbox.occurred_at IS 'UTC instant when the domain transaction recorded the event';

CREATE INDEX outbox_occurred_at_idx ON outbox (occurred_at);
