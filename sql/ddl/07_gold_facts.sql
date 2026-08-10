-- ReconcileIQ — DDL 07: gold facts

-- Atomic working transactions (from silver.transaction_working). Volume + rate denominators.
CREATE TABLE IF NOT EXISTS gold.fact_transaction (
    fact_transaction_id  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id               BIGINT NOT NULL,                          -- degenerate lineage key
    transaction_date_key INTEGER NOT NULL REFERENCES gold.dim_date(date_key),
    transaction_type_key SMALLINT REFERENCES gold.dim_transaction_type(transaction_type_key),
    source_system_key    SMALLINT REFERENCES gold.dim_source_system(source_system_key),
    transaction_id       TEXT,                                     -- degenerate business id
    amount               NUMERIC(18,2),
    transaction_count    INTEGER NOT NULL DEFAULT 1
);

-- Atomic working settlements (from silver.settlement_working). SLA + late analysis.
CREATE TABLE IF NOT EXISTS gold.fact_settlement (
    fact_settlement_id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id               BIGINT NOT NULL,
    transaction_date_key INTEGER REFERENCES gold.dim_date(date_key),
    settlement_date_key  INTEGER REFERENCES gold.dim_date(date_key),
    settlement_status_key SMALLINT REFERENCES gold.dim_settlement_status(settlement_status_key),
    source_system_key    SMALLINT REFERENCES gold.dim_source_system(source_system_key),
    settlement_id        TEXT,
    transaction_id       TEXT,
    settlement_batch_id  TEXT,                                     -- degenerate
    original_amount      NUMERIC(18,2),
    settled_amount       NUMERIC(18,2),
    settlement_lag_hours NUMERIC,                                  -- settlement - transaction time
    sla_compliant        BOOLEAN,
    settlement_count     INTEGER NOT NULL DEFAULT 1
);

-- Reconciliation cases (case grain, from recon.reconciliation_result). KPI-1/2/3.
CREATE TABLE IF NOT EXISTS gold.fact_reconciliation_case (
    fact_recon_case_id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id               BIGINT NOT NULL,
    evaluation_date_key  INTEGER NOT NULL REFERENCES gold.dim_date(date_key),
    reconciliation_status_key SMALLINT NOT NULL REFERENCES gold.dim_reconciliation_status(reconciliation_status_key),
    transaction_type_key SMALLINT REFERENCES gold.dim_transaction_type(transaction_type_key),
    reconciliation_id    BIGINT,                                   -- degenerate ref to recon header
    transaction_id       TEXT,
    value_at_risk        NUMERIC(18,2) NOT NULL DEFAULT 0,
    is_matched           BOOLEAN NOT NULL,
    case_count           INTEGER NOT NULL DEFAULT 1
);

-- Reconciliation exception conditions (condition grain, from recon.reconciliation_exception). KPI-7/8.
CREATE TABLE IF NOT EXISTS gold.fact_reconciliation_exception (
    fact_recon_exc_id    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id               BIGINT NOT NULL,
    evaluation_date_key  INTEGER NOT NULL REFERENCES gold.dim_date(date_key),
    reconciliation_status_key SMALLINT NOT NULL REFERENCES gold.dim_reconciliation_status(reconciliation_status_key),
    severity_key         SMALLINT REFERENCES gold.dim_severity(severity_key),
    reconciliation_id    BIGINT,                                   -- degenerate ref to the case
    participant_row_count INTEGER,                                 -- physical rows involved (for KPI-7 senses)
    excess_duplicate_count INTEGER,                                -- rows beyond the canonical first (KPI-7)
    exception_count      INTEGER NOT NULL DEFAULT 1
);

-- DQ results (rule x run grain, from dq.data_quality_result). KPI-4/5.
CREATE TABLE IF NOT EXISTS gold.fact_dq_result (
    fact_dq_result_id    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id               BIGINT NOT NULL,
    business_date_key    INTEGER NOT NULL REFERENCES gold.dim_date(date_key),
    dq_rule_key          BIGINT NOT NULL REFERENCES gold.dim_dq_rule(dq_rule_key),
    severity_key         SMALLINT REFERENCES gold.dim_severity(severity_key),
    records_evaluated    BIGINT NOT NULL,
    records_failed       BIGINT NOT NULL,
    failure_rate         NUMERIC NOT NULL,
    pass_fail            BOOLEAN NOT NULL
);

-- Pipeline run summary (run grain, from meta + recon.reconciliation_run). KPI-9.
CREATE TABLE IF NOT EXISTS gold.fact_pipeline_run (
    fact_pipeline_run_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id               BIGINT NOT NULL,
    run_date_key         INTEGER NOT NULL REFERENCES gold.dim_date(date_key),
    success_flag         BOOLEAN NOT NULL,
    duration_seconds     NUMERIC,
    eligible_count       BIGINT,
    evaluated_count      BIGINT,
    deferred_within_sla_count BIGINT
);

-- Early-warning monitoring (metric x run grain, from dq.early_warning_result).
CREATE TABLE IF NOT EXISTS gold.fact_early_warning (
    fact_early_warning_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id               BIGINT NOT NULL,
    business_date_key    INTEGER NOT NULL REFERENCES gold.dim_date(date_key),
    severity_key         SMALLINT REFERENCES gold.dim_severity(severity_key),
    metric               TEXT NOT NULL,                            -- degenerate categorical
    monitoring_status    TEXT NOT NULL,                            -- OK|FLAGGED|INSUFFICIENT_HISTORY (degenerate)
    actual_value         NUMERIC,
    baseline_value       NUMERIC,
    expected_low         NUMERIC,
    expected_high        NUMERIC,
    history_observation_count INTEGER
);
