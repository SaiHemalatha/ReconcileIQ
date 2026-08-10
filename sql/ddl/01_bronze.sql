-- ReconcileIQ — DDL 01: bronze.raw_transaction
-- Immutable raw landing for PaySim operational transactions.
-- Preserves the 11 source columns verbatim + lineage/audit columns + deterministic transaction_id.

CREATE TABLE IF NOT EXISTS bronze.raw_transaction (
    -- Immutable lineage anchor: 1-based row position in the unchanged PaySim source file.
    source_row_num   BIGINT       NOT NULL,

    -- Deterministic business key: 'TXN-' + zero-padded 8-digit source_row_num (e.g. TXN-00000001).
    -- Generated at load; stable across reruns because it derives from source_row_num.
    transaction_id   TEXT         NOT NULL,

    -- The 11 original PaySim columns, preserved verbatim (types match profiling).
    step             INTEGER      NOT NULL,   -- hourly counter, observed range 1..743
    type             TEXT         NOT NULL,   -- CASH_IN | CASH_OUT | DEBIT | PAYMENT | TRANSFER
    amount           NUMERIC(18,2) NOT NULL,  -- exact decimal money (avoid float rounding)
    "nameOrig"       TEXT         NOT NULL,   -- originator id (quoted to keep PaySim's exact casing)
    "oldbalanceOrg"  NUMERIC(18,2) NOT NULL,
    "newbalanceOrig" NUMERIC(18,2) NOT NULL,
    "nameDest"       TEXT         NOT NULL,
    "oldbalanceDest" NUMERIC(18,2) NOT NULL,
    "newbalanceDest" NUMERIC(18,2) NOT NULL,
    "isFraud"        SMALLINT     NOT NULL,   -- retained for lineage fidelity; OUT of scope downstream
    "isFlaggedFraud" SMALLINT     NOT NULL,

    -- Lineage / audit columns.
    run_id           BIGINT       NOT NULL,   -- which pipeline run loaded this row (FK added later)
    source_system_id SMALLINT     NOT NULL,   -- which source system (operational); FK added later
    source_file      TEXT         NOT NULL,   -- original filename, for provenance
    ingested_at      TIMESTAMPTZ  NOT NULL DEFAULT now(),  -- when this row landed

    -- Idempotency guard: the deterministic id is the natural key, so re-loading the same
    -- source row cannot create a duplicate (satisfies the Phase 6 idempotency constraint).
    CONSTRAINT pk_bronze_raw_transaction PRIMARY KEY (transaction_id)
);

-- Index to look up / order by original source position efficiently.
CREATE INDEX IF NOT EXISTS ix_bronze_raw_txn_source_row
    ON bronze.raw_transaction (source_row_num);
