-- ReconcileIQ — DDL 06: gold dimensions (conformed)

-- Role-played date dimension. One row per calendar date; facts reference it via role-named keys.
CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_key      INTEGER PRIMARY KEY,   -- YYYYMMDD surrogate (e.g. 20240115)
    full_date     DATE    NOT NULL UNIQUE,
    day           SMALLINT NOT NULL,
    month         SMALLINT NOT NULL,
    month_name    TEXT    NOT NULL,
    quarter       SMALLINT NOT NULL,
    year          SMALLINT NOT NULL,
    day_of_week   SMALLINT NOT NULL,
    day_name      TEXT    NOT NULL,
    is_weekend    BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.dim_transaction_type (
    transaction_type_key SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    txn_type             TEXT NOT NULL UNIQUE   -- CASH_IN|CASH_OUT|DEBIT|PAYMENT|TRANSFER
);

CREATE TABLE IF NOT EXISTS gold.dim_source_system (
    source_system_key SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_system_id  SMALLINT NOT NULL UNIQUE,   -- conforms from meta.source_system
    name              TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.dim_settlement_status (
    settlement_status_key SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    settlement_status     TEXT NOT NULL UNIQUE   -- SETTLED|PENDING|FAILED
);

-- Conformed across the case header (primary_status) and the exception fact (exception_type).
-- MATCHED is valid only on the case fact, never as an exception (enforced upstream in recon).
CREATE TABLE IF NOT EXISTS gold.dim_reconciliation_status (
    reconciliation_status_key SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    status                    TEXT NOT NULL UNIQUE,   -- the 9 statuses
    is_exception              BOOLEAN NOT NULL        -- FALSE only for MATCHED
);

CREATE TABLE IF NOT EXISTS gold.dim_severity (
    severity_key SMALLINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    severity     TEXT NOT NULL UNIQUE,   -- Critical|High|Medium|Low
    rank         SMALLINT NOT NULL       -- ordering for sorting (1=Critical..4=Low)
);

-- Conforms from dq.data_quality_rule versions (one row per rule version).
CREATE TABLE IF NOT EXISTS gold.dim_dq_rule (
    dq_rule_key    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    rule_sk        BIGINT NOT NULL UNIQUE,   -- conforms from dq.data_quality_rule
    rule_key       TEXT NOT NULL,
    config_version TEXT NOT NULL,
    rule_name      TEXT NOT NULL,
    dimension      TEXT NOT NULL,
    target_dataset TEXT NOT NULL
);
