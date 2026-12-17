-- Gold publication log (spec §7.4, §7.6, §8.5).
--
-- One row per dataset per run of `processing/gold/build.py`, whatever the outcome. The Iceberg
-- snapshot records only what was published; this table also records what was refused: a
-- dataset BLOCKED by the DQ gate or FAILED keeps its previous snapshot, and the reason is
-- here. It also keeps what each build left out (orphans, §8.3), so the Data API can show it
-- next to the numbers (§7.6).

CREATE TABLE IF NOT EXISTS gold_publishes (
    publish_id      TEXT        PRIMARY KEY,          -- sha256(dataset|as_of_date|started_at)[:16]
    job_id          TEXT        NOT NULL,             -- one run of the Gold job: every dataset it tried
    dataset         TEXT        NOT NULL,             -- table name without schema: monthly_revenue_v2
    as_of_date      DATE        NOT NULL,             -- the day the dataset answers for
    status          TEXT        NOT NULL,             -- PUBLISHED, BLOCKED, FAILED
    started_at      TIMESTAMPTZ NOT NULL,
    finished_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    snapshot_id     BIGINT,                           -- the Iceberg snapshot it committed; PUBLISHED only
    row_count       BIGINT,                           -- rows published; for a daily snapshot, that day's rows
    excluded        JSONB,                            -- {"orphan_claims": 3}: rows left out, and why
    gate            JSONB,                            -- the DQ gate's rate per Silver input (§8.5)
    error           TEXT,                             -- why it was BLOCKED or FAILED
    pipeline_run_id TEXT,                             -- Airflow run id, when orchestrated (§9)
    CONSTRAINT gold_publishes_status_check CHECK (status IN ('PUBLISHED', 'BLOCKED', 'FAILED')),
    CONSTRAINT gold_publishes_snapshot_check CHECK (status <> 'PUBLISHED' OR snapshot_id IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS gold_publishes_by_dataset ON gold_publishes (dataset, finished_at DESC);
CREATE INDEX IF NOT EXISTS gold_publishes_by_job ON gold_publishes (job_id);
