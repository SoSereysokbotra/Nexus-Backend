-- Silver bookkeeping (spec §7.2, §7.3).
--
-- A Silver run processes the Bronze batches that no earlier run has processed, so the
-- platform needs to know which batches a table already contains. Two tables: one row per
-- Silver run (its outcome), and one row per (entity, batch) that a run has loaded.
--
-- A batch is recorded only when its run COMMITS, in the same transaction as the outcome, so
-- a failed run leaves its batches pending and the next run picks them up again. The MERGE in
-- Silver is idempotent, so re-processing a batch is harmless; forgetting one is not.

CREATE TABLE IF NOT EXISTS silver_runs (
    run_id      TEXT        PRIMARY KEY,          -- sha256(entity|first batch|last batch|attempted_at)[:16]
    entity      TEXT        NOT NULL,             -- crm.customers
    status      TEXT        NOT NULL,             -- RUNNING, COMMITTED, FAILED
    full_rebuild BOOLEAN    NOT NULL DEFAULT false,
    started_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    source_batches JSONB,                          -- the batch ids the run read
    rows_upserted  BIGINT,
    rows_quarantined BIGINT,
    rows_dropped   BIGINT,                         -- duplicate record versions dropped before the load
    error       TEXT,
    CONSTRAINT silver_runs_status_check CHECK (status IN ('RUNNING', 'COMMITTED', 'FAILED'))
);

CREATE INDEX IF NOT EXISTS silver_runs_by_entity ON silver_runs (entity, started_at DESC);

-- Which Bronze batch each Silver table already holds. A batch that is loaded twice is not a
-- correctness problem (the MERGE is idempotent) but it is wasted work, and this is how a run
-- knows what is pending.
CREATE TABLE IF NOT EXISTS silver_batches (
    entity       TEXT        NOT NULL,
    batch_id     TEXT        NOT NULL,
    run_id       TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (entity, batch_id)
);
