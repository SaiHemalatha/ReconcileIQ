-- ReconcileIQ — DDL 05: recon (reconciliation engine)

-- One row per reconciliation stage execution (per run). Carries deferred-population visibility.
CREATE TABLE IF NOT EXISTS recon.reconciliation_run (
    reconciliation_run_id  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id                 BIGINT   NOT NULL REFERENCES meta.pipeline_run(run_id),
    eligible_count         BIGINT   NOT NULL DEFAULT 0,
    evaluated_count        BIGINT   NOT NULL DEFAULT 0,
    deferred_within_sla_count BIGINT NOT NULL DEFAULT 0,
    matched_count          BIGINT   NOT NULL DEFAULT 0,
    exception_count        BIGINT   NOT NULL DEFAULT 0,
    status                 TEXT     NOT NULL DEFAULT 'RUNNING',
    executed_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_recon_run UNIQUE (run_id),
    CONSTRAINT ck_recon_run_status CHECK (status IN ('RUNNING','SUCCESS','FAILED'))
);

-- HEADER — one row per reconciliation CASE (business match group) per run. Business outcome only.
-- transaction_id/settlement_id nullable (orphan has no txn; missing has no settlement). No row refs here.
CREATE TABLE IF NOT EXISTS recon.reconciliation_result (
    reconciliation_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reconciliation_run_id BIGINT   NOT NULL REFERENCES recon.reconciliation_run(reconciliation_run_id),
    run_id                BIGINT   NOT NULL REFERENCES meta.pipeline_run(run_id),
    transaction_id        TEXT,                       -- nullable: absent for ORPHAN_SETTLEMENT
    settlement_id         TEXT,                       -- nullable: absent for MISSING_SETTLEMENT
    primary_status        TEXT     NOT NULL,          -- one of the 9 statuses (precedence winner)
    value_at_risk         NUMERIC(18,2) NOT NULL DEFAULT 0,  -- exposure, not confirmed loss
    evaluated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT ck_recon_primary_status CHECK (primary_status IN
        ('MATCHED','MISSING_SETTLEMENT','ORPHAN_SETTLEMENT','AMOUNT_MISMATCH',
         'DUPLICATE_TRANSACTION','DUPLICATE_SETTLEMENT','LATE_SETTLEMENT',
         'INVALID_REFERENCE','OTHER_EXCEPTION'))
);

-- Which physical working rows participate in a case (grain: one participant per case).
CREATE TABLE IF NOT EXISTS recon.reconciliation_participant (
    participant_id    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reconciliation_id BIGINT NOT NULL REFERENCES recon.reconciliation_result(reconciliation_id),
    feed_type         TEXT   NOT NULL,               -- 'transaction' | 'settlement'
    working_row_id    BIGINT NOT NULL,               -- txn_row_id / stl_row_id (soft ref)
    business_id       TEXT,                           -- transaction_id / settlement_id (for convenience)
    CONSTRAINT ck_recon_part_feed CHECK (feed_type IN ('transaction','settlement'))
);

-- What went wrong: every detected condition on a case (INCLUDING the one promoted to primary).
-- severity frozen at detection. Invariants (MATCHED => 0 rows; non-MATCHED => >=1 incl. the primary)
-- are enforced by the engine, not a DB constraint (they span rows).
CREATE TABLE IF NOT EXISTS recon.reconciliation_exception (
    recon_exception_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    reconciliation_id  BIGINT NOT NULL REFERENCES recon.reconciliation_result(reconciliation_id),
    run_id             BIGINT NOT NULL REFERENCES meta.pipeline_run(run_id),
    exception_type     TEXT   NOT NULL,               -- one of the 8 non-MATCHED conditions
    severity_snapshot  TEXT   NOT NULL,
    detail             TEXT,
    detected_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT ck_recon_exc_type CHECK (exception_type IN
        ('MISSING_SETTLEMENT','ORPHAN_SETTLEMENT','AMOUNT_MISMATCH',
         'DUPLICATE_TRANSACTION','DUPLICATE_SETTLEMENT','LATE_SETTLEMENT',
         'INVALID_REFERENCE','OTHER_EXCEPTION')),
    CONSTRAINT ck_recon_exc_sev CHECK (severity_snapshot IN ('Critical','High','Medium','Low'))
);

-- BRIDGE — which participants support a given exception (zero/one/many).
CREATE TABLE IF NOT EXISTS recon.reconciliation_exception_participant (
    recon_exception_id BIGINT NOT NULL REFERENCES recon.reconciliation_exception(recon_exception_id),
    participant_id     BIGINT NOT NULL REFERENCES recon.reconciliation_participant(participant_id),
    CONSTRAINT pk_recon_exc_part PRIMARY KEY (recon_exception_id, participant_id)
);

-- ================================================================
-- Phase 11: executable reconciliation taxonomy
-- Exact case statuses: MATCHED + nine controlled exception classes.
-- ================================================================

ALTER TABLE recon.reconciliation_result
    DROP CONSTRAINT IF EXISTS ck_recon_primary_status;

ALTER TABLE recon.reconciliation_result
    ADD CONSTRAINT ck_recon_primary_status CHECK (
        primary_status IN (
            'MATCHED',
            'DUPLICATE_TRANSACTION',
            'DUPLICATE_SETTLEMENT',
            'AMOUNT_MISMATCH',
            'LATE_SETTLEMENT',
            'SETTLEMENT_FAILED',
            'PENDING_BEYOND_SLA',
            'MISSING_SETTLEMENT',
            'INVALID_REFERENCE',
            'ORPHAN_SETTLEMENT'
        )
    );

ALTER TABLE recon.reconciliation_exception
    DROP CONSTRAINT IF EXISTS ck_recon_exc_type;

ALTER TABLE recon.reconciliation_exception
    ADD CONSTRAINT ck_recon_exc_type CHECK (
        exception_type IN (
            'DUPLICATE_TRANSACTION',
            'DUPLICATE_SETTLEMENT',
            'AMOUNT_MISMATCH',
            'LATE_SETTLEMENT',
            'SETTLEMENT_FAILED',
            'PENDING_BEYOND_SLA',
            'MISSING_SETTLEMENT',
            'INVALID_REFERENCE',
            'ORPHAN_SETTLEMENT'
        )
    );

CREATE INDEX IF NOT EXISTS ix_recon_result_run_status
    ON recon.reconciliation_result(run_id, primary_status);

CREATE INDEX IF NOT EXISTS ix_recon_result_run_txn
    ON recon.reconciliation_result(run_id, transaction_id);

CREATE INDEX IF NOT EXISTS ix_recon_participant_case
    ON recon.reconciliation_participant(reconciliation_id);

CREATE INDEX IF NOT EXISTS ix_recon_exception_run_type
    ON recon.reconciliation_exception(run_id, exception_type);

CREATE INDEX IF NOT EXISTS ix_recon_exception_case
    ON recon.reconciliation_exception(reconciliation_id);
