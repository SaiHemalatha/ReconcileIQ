-- ReconcileIQ — DDL 03: silver (standardized baseline + defected working feeds + quarantine)

-- Settlement batch metadata (relocated here; created during settlement generation).
-- Metadata only — counts/amounts are computed from settlement_working, not stored.
CREATE TABLE IF NOT EXISTS silver.settlement_batch (
    settlement_batch_id TEXT        PRIMARY KEY,     -- e.g. 'BATCH-20240101' (one batch per settlement date)
    batch_status        TEXT        NOT NULL,        -- baseline batch is always SETTLED (working health derived later)
    batch_datetime      TIMESTAMPTZ NOT NULL,
    run_id              BIGINT      NOT NULL REFERENCES meta.pipeline_run(run_id),
    CONSTRAINT ck_settlement_batch_status CHECK (batch_status = 'SETTLED'),
    CONSTRAINT ck_settlement_batch_id_format CHECK (settlement_batch_id ~ '^BATCH-[0-9]{8}$')
);

-- Standardized, IMMUTABLE transactions. Clean snake_case; derived datetime/date; fabricated currency.
-- transaction_id format is guaranteed here (baseline is clean).
CREATE TABLE IF NOT EXISTS silver.transaction_baseline (
    transaction_id       TEXT          PRIMARY KEY,
    source_row_num       BIGINT        NOT NULL,
    step                 INTEGER       NOT NULL,
    transaction_datetime TIMESTAMPTZ   NOT NULL,     -- derived from step + chosen start date
    transaction_date     DATE          NOT NULL,     -- date part, for daily batching/dim_date
    txn_type             TEXT          NOT NULL,
    amount               NUMERIC(18,2) NOT NULL,
    currency             CHAR(3)       NOT NULL,      -- fabricated single currency
    name_orig            TEXT          NOT NULL,
    old_balance_orig     NUMERIC(18,2) NOT NULL,
    new_balance_orig     NUMERIC(18,2) NOT NULL,
    name_dest            TEXT          NOT NULL,
    old_balance_dest     NUMERIC(18,2) NOT NULL,
    new_balance_dest     NUMERIC(18,2) NOT NULL,
    is_merchant_dest     BOOLEAN       NOT NULL,      -- name_dest starts with 'M' (PaySim quirk flag)
    run_id               BIGINT        NOT NULL REFERENCES meta.pipeline_run(run_id),
    CONSTRAINT ck_txn_baseline_id_format CHECK (transaction_id ~ '^TXN-[0-9]{8}$'),
    CONSTRAINT ck_txn_baseline_type CHECK (txn_type IN ('CASH_IN','CASH_OUT','DEBIT','PAYMENT','TRANSFER'))
);

-- Standardized, IMMUTABLE settlements for eligible transactions. STL- id; deterministic (simulator).
CREATE TABLE IF NOT EXISTS silver.settlement_baseline (
    settlement_id          TEXT          PRIMARY KEY,
    transaction_id         TEXT          NOT NULL REFERENCES silver.transaction_baseline(transaction_id),
    settlement_batch_id    TEXT          NOT NULL REFERENCES silver.settlement_batch(settlement_batch_id),
    settlement_datetime    TIMESTAMPTZ   NOT NULL,
    settlement_date        DATE          NOT NULL,
    original_amount        NUMERIC(18,2) NOT NULL,   -- copied from the transaction at generation
    settled_amount         NUMERIC(18,2) NOT NULL,
    settlement_status      TEXT          NOT NULL,    -- SETTLED | PENDING | FAILED
    settlement_currency    CHAR(3)       NOT NULL,
    processing_timestamp   TIMESTAMPTZ   NOT NULL,
    run_id                 BIGINT        NOT NULL REFERENCES meta.pipeline_run(run_id),
    CONSTRAINT ck_stl_baseline_id_format CHECK (settlement_id ~ '^STL-[0-9]{8}$'),
    CONSTRAINT ck_stl_baseline_status CHECK (settlement_status = 'SETTLED')
);

-- DEFECTED working transactions consumed by DQ/recon. Surrogate PK; business id NON-unique;
-- NO format CHECK and NO FK (malformed/duplicate/orphan values are intentional).
-- No clean/original id is stored here (that would leak the answer to the detector).
CREATE TABLE IF NOT EXISTS silver.transaction_working (
    txn_row_id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transaction_id       TEXT          NOT NULL,     -- possibly malformed/duplicated by injection
    transaction_datetime TIMESTAMPTZ,
    transaction_date     DATE,
    txn_type             TEXT,
    amount               NUMERIC(18,2),
    currency             CHAR(3),
    name_orig            TEXT,
    name_dest            TEXT,
    is_merchant_dest     BOOLEAN,
    run_id               BIGINT        NOT NULL REFERENCES meta.pipeline_run(run_id)
);

-- DEFECTED working settlements consumed by DQ/recon. Surrogate PK; ids NON-unique; no FK/format CHECK.
CREATE TABLE IF NOT EXISTS silver.settlement_working (
    stl_row_id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    settlement_id        TEXT          NOT NULL,     -- possibly malformed/duplicated
    transaction_id       TEXT,                       -- possibly malformed/invalid/orphaned reference
    settlement_batch_id  TEXT,
    settlement_datetime  TIMESTAMPTZ,
    settlement_date      DATE,
    original_amount      NUMERIC(18,2),
    settled_amount       NUMERIC(18,2),
    settlement_status    TEXT,
    settlement_currency  CHAR(3),
    processing_timestamp TIMESTAMPTZ,
    run_id               BIGINT        NOT NULL REFERENCES meta.pipeline_run(run_id)
);

-- Structurally rejected records only (records that can't be parsed into a working row).
CREATE TABLE IF NOT EXISTS silver.quarantine (
    quarantine_id    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id           BIGINT NOT NULL REFERENCES meta.pipeline_run(run_id),
    feed_type        TEXT   NOT NULL,   -- 'transaction' | 'settlement'
    raw_payload      TEXT,              -- the offending record as received
    rejection_reason TEXT   NOT NULL,
    quarantined_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT ck_quarantine_feed CHECK (feed_type IN ('transaction','settlement'))
);
