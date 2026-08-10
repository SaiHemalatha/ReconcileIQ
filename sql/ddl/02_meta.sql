-- ReconcileIQ — DDL 02: meta (control plane + isolated ground truth)

-- Source systems registry (operational System A, settlement System B).
CREATE TABLE IF NOT EXISTS meta.source_system (
    source_system_id SMALLINT     PRIMARY KEY,
    name             TEXT         NOT NULL UNIQUE,   -- e.g. 'operational', 'settlement'
    description      TEXT
);

-- Immutable configuration snapshots: what actually ran, for reproducibility/audit.
-- Stores NON-SECRET runtime/business config only (settlement rules, DQ rules, tolerances,
-- injection settings, early-warning thresholds, seed). NEVER credentials/API keys.
CREATE TABLE IF NOT EXISTS meta.config_snapshot (
    config_snapshot_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    config_version   TEXT         NOT NULL,          -- human-readable version label
    config_hash      TEXT         NOT NULL,          -- hash of the payload for integrity/dedup
    seed             BIGINT       NOT NULL,          -- deterministic randomness seed
    payload          JSONB        NOT NULL,          -- the full non-secret config that ran
    captured_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uq_config_snapshot_hash UNIQUE (config_hash)
);

-- One row per pipeline execution. run_id is the degenerate lineage key carried everywhere.
CREATE TABLE IF NOT EXISTS meta.pipeline_run (
    run_id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    business_date      DATE         NOT NULL,        -- the simulated date processed
    config_snapshot_id BIGINT       NOT NULL REFERENCES meta.config_snapshot(config_snapshot_id),
    status             TEXT         NOT NULL DEFAULT 'RUNNING',  -- RUNNING|SUCCESS|FAILED
    started_at         TIMESTAMPTZ  NOT NULL DEFAULT now(),
    ended_at           TIMESTAMPTZ,
    CONSTRAINT ck_pipeline_run_status CHECK (status IN ('RUNNING','SUCCESS','FAILED'))
);

-- One row per stage execution ATTEMPT within a run (attempt_number allows retries).
CREATE TABLE IF NOT EXISTS meta.pipeline_stage_run (
    stage_run_id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id         BIGINT      NOT NULL REFERENCES meta.pipeline_run(run_id),
    stage_name     TEXT        NOT NULL,             -- e.g. 'ingest','clean','settlement','dq','recon'
    attempt_number SMALLINT    NOT NULL DEFAULT 1,
    status         TEXT        NOT NULL DEFAULT 'RUNNING',
    started_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at       TIMESTAMPTZ,
    rows_in        BIGINT,
    rows_out       BIGINT,
    rows_rejected  BIGINT,
    error_summary  TEXT,
    CONSTRAINT ck_stage_run_status CHECK (status IN ('RUNNING','SUCCESS','FAILED')),
    CONSTRAINT uq_stage_run UNIQUE (run_id, stage_name, attempt_number)
);

-- ISOLATED ground truth: what the injector actually injected. Read ONLY by the evaluation
-- harness. Reconciliation/DQ must never SELECT this. Grants are applied in a later step.
CREATE TABLE IF NOT EXISTS meta.anomaly_ground_truth (
    ground_truth_id  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id           BIGINT   NOT NULL REFERENCES meta.pipeline_run(run_id),
    anomaly_type     TEXT     NOT NULL,              -- e.g. MISSING_SETTLEMENT, AMOUNT_MISMATCH...
    injection_action TEXT     NOT NULL,              -- INSERT | REMOVE | MODIFY | DUPLICATE
    business_case_id TEXT,                           -- the transaction_id / case this concerns
    injected_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT ck_gt_action CHECK (injection_action IN ('INSERT','REMOVE','MODIFY','DUPLICATE'))
);

-- Affected-record references for a ground-truth entry: ZERO, ONE, or MANY.
-- (A child table, because MISSING_SETTLEMENT has no surviving working row while
--  duplicates affect several — a single id column couldn't represent this.)
CREATE TABLE IF NOT EXISTS meta.anomaly_ground_truth_ref (
    ref_id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ground_truth_id BIGINT NOT NULL REFERENCES meta.anomaly_ground_truth(ground_truth_id),
    ref_stage       TEXT   NOT NULL,   -- 'baseline' (pre-injection) or 'working' (post-injection)
    feed_type       TEXT   NOT NULL,   -- 'transaction' or 'settlement'
    record_ref      TEXT   NOT NULL,   -- id/row reference of the affected record
    CONSTRAINT ck_gt_ref_stage CHECK (ref_stage IN ('baseline','working')),
    CONSTRAINT ck_gt_ref_feed  CHECK (feed_type IN ('transaction','settlement'))
);
