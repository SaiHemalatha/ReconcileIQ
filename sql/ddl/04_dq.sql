-- ReconcileIQ — DDL 04: dq (data quality framework)

-- Versioned rule registry. Business key (rule_key, config_version); historical versions IMMUTABLE.
CREATE TABLE IF NOT EXISTS dq.data_quality_rule (
    rule_sk         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    rule_key        TEXT     NOT NULL,               -- stable business key, e.g. 'txn_id_format'
    config_version  TEXT     NOT NULL,               -- which config version defined this rule
    rule_name       TEXT     NOT NULL,
    target_dataset  TEXT     NOT NULL,               -- e.g. 'transaction_working','settlement_working'
    target_column   TEXT,                            -- nullable (some rules are row/multi-column)
    dimension       TEXT     NOT NULL,               -- completeness|uniqueness|validity|referential|consistency|timeliness
    severity        TEXT     NOT NULL,               -- Critical|High|Medium|Low (rule's default severity)
    threshold       NUMERIC,                         -- optional tolerance/threshold
    description     TEXT,
    is_active       BOOLEAN  NOT NULL DEFAULT TRUE,
    CONSTRAINT uq_dq_rule_version UNIQUE (rule_key, config_version),
    CONSTRAINT ck_dq_rule_dimension CHECK (dimension IN
        ('completeness','uniqueness','validity','referential','consistency','timeliness')),
    CONSTRAINT ck_dq_rule_severity CHECK (severity IN ('Critical','High','Medium','Low'))
);

-- Per-rule execution outcome (grain: one row per rule per run). Feeds KPI-4/5.
CREATE TABLE IF NOT EXISTS dq.data_quality_result (
    result_id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id            BIGINT   NOT NULL REFERENCES meta.pipeline_run(run_id),
    rule_sk           BIGINT   NOT NULL REFERENCES dq.data_quality_rule(rule_sk),
    records_evaluated BIGINT   NOT NULL,
    records_failed    BIGINT   NOT NULL,
    failure_rate      NUMERIC  NOT NULL,             -- records_failed / records_evaluated
    pass_fail         BOOLEAN  NOT NULL,             -- TRUE = passed (within threshold)
    executed_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_dq_result UNIQUE (run_id, rule_sk)
);

-- Failing records (grain: one per failing record per rule per run).
-- severity is FROZEN at detection (does not change if a later config edits the rule).
-- Keeps BOTH the working-row surrogate AND business ids so null/corrupt-key failures stay traceable.
CREATE TABLE IF NOT EXISTS dq.data_quality_exception (
    exception_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    result_id         BIGINT   NOT NULL REFERENCES dq.data_quality_result(result_id),
    run_id            BIGINT   NOT NULL REFERENCES meta.pipeline_run(run_id),
    feed_type         TEXT     NOT NULL,             -- 'transaction' | 'settlement'
    working_row_id    BIGINT,                        -- txn_row_id / stl_row_id (soft ref)
    business_id       TEXT,                          -- transaction_id / settlement_id (may be null/corrupt)
    severity_snapshot TEXT     NOT NULL,             -- FROZEN severity at detection
    detected_value    TEXT,                          -- the offending value / reason detail
    detected_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT ck_dq_exc_feed CHECK (feed_type IN ('transaction','settlement')),
    CONSTRAINT ck_dq_exc_sev  CHECK (severity_snapshot IN ('Critical','High','Medium','Low'))
);

-- Early-warning monitoring: one row per (metric, run), including OK / FLAGGED / INSUFFICIENT_HISTORY.
-- Full monitoring history (not just breaches). A view later filters status='FLAGGED' for consumers.
CREATE TABLE IF NOT EXISTS dq.early_warning_result (
    ew_result_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id            BIGINT   NOT NULL REFERENCES meta.pipeline_run(run_id),
    business_date     DATE     NOT NULL,
    metric            TEXT     NOT NULL,             -- transaction_volume|settlement_volume|dq_failure_rate|recon_exception_rate
    actual_value      NUMERIC,
    baseline_value    NUMERIC,                       -- what actual was compared against
    expected_low      NUMERIC,
    expected_high     NUMERIC,
    history_observation_count INTEGER,               -- how many history points informed the baseline
    monitoring_status TEXT     NOT NULL,             -- OK | FLAGGED | INSUFFICIENT_HISTORY
    severity          TEXT,                          -- set when FLAGGED
    detected_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT ck_ew_status CHECK (monitoring_status IN ('OK','FLAGGED','INSUFFICIENT_HISTORY')),
    CONSTRAINT uq_ew_metric_run UNIQUE (run_id, metric)
);

-- ============================================================================
-- Phase 10: Initial executable DQ rule registry — config version 1.0
-- Strict rules use threshold = 0 failure-rate tolerance.
-- ============================================================================

INSERT INTO dq.data_quality_rule (
    rule_key,
    config_version,
    rule_name,
    target_dataset,
    target_column,
    dimension,
    severity,
    threshold,
    description,
    is_active
)
VALUES

(
    'txn_id_unique',
    '1.0',
    'Transaction ID Uniqueness',
    'transaction_working',
    'transaction_id',
    'uniqueness',
    'High',
    0,
    'Each transaction_id must appear exactly once within the run-scoped transaction working feed.',
    TRUE
),

(
    'settlement_id_unique',
    '1.0',
    'Settlement ID Uniqueness',
    'settlement_working',
    'settlement_id',
    'uniqueness',
    'High',
    0,
    'Each settlement_id must appear exactly once within the run-scoped settlement working feed.',
    TRUE
),

(
    'txn_required_fields',
    '1.0',
    'Transaction Required Fields',
    'transaction_working',
    NULL,
    'completeness',
    'Critical',
    0,
    'transaction_id, transaction_datetime, transaction_date, txn_type, amount and currency are required.',
    TRUE
),

(
    'settlement_required_fields',
    '1.0',
    'Settlement Required Fields',
    'settlement_working',
    NULL,
    'completeness',
    'Critical',
    0,
    'settlement_id, transaction_id, original_amount, settled_amount, settlement_status and settlement_currency are required. Settlement timestamps are status-aware and are not universally required.',
    TRUE
),

(
    'txn_id_format',
    '1.0',
    'Transaction ID Format',
    'transaction_working',
    'transaction_id',
    'validity',
    'High',
    0,
    'Non-null transaction_id must match TXN followed by exactly eight numeric digits.',
    TRUE
),

(
    'settlement_id_format',
    '1.0',
    'Settlement ID Format',
    'settlement_working',
    'settlement_id',
    'validity',
    'High',
    0,
    'Non-null settlement_id must match STL followed by exactly eight numeric digits.',
    TRUE
),

(
    'txn_domain',
    '1.0',
    'Transaction Domain Validity',
    'transaction_working',
    NULL,
    'validity',
    'High',
    0,
    'txn_type must be one of CASH_IN, CASH_OUT, DEBIT, PAYMENT or TRANSFER and currency must be USD.',
    TRUE
),

(
    'settlement_domain',
    '1.0',
    'Settlement Domain Validity',
    'settlement_working',
    NULL,
    'validity',
    'High',
    0,
    'settlement_status must be SETTLED, PENDING or FAILED and settlement_currency must be USD.',
    TRUE
),

(
    'txn_amount_domain',
    '1.0',
    'Transaction Amount Domain',
    'transaction_working',
    'amount',
    'validity',
    'Medium',
    0,
    'Transaction amount must be non-null and non-negative.',
    TRUE
),

(
    'settlement_amount_domain',
    '1.0',
    'Settlement Amount Domain',
    'settlement_working',
    NULL,
    'validity',
    'Medium',
    0,
    'Settlement original_amount and settled_amount must be non-null and non-negative.',
    TRUE
),

(
    'settlement_txn_ref_format',
    '1.0',
    'Settlement Transaction Reference Format',
    'settlement_working',
    'transaction_id',
    'validity',
    'High',
    0,
    'Every non-null settlement transaction reference must match TXN followed by exactly eight numeric digits.',
    TRUE
),

(
    'settlement_txn_ref_exists',
    '1.0',
    'Settlement Transaction Reference Resolution',
    'settlement_working',
    'transaction_id',
    'referential',
    'High',
    0,
    'Every structurally valid settlement transaction reference must resolve to a transaction in the same run-scoped working feed.',
    TRUE
)

ON CONFLICT (rule_key, config_version) DO NOTHING;


-- Consumer-facing alert view: OK and INSUFFICIENT_HISTORY remain in the
-- result history, while only true breaches appear here.
CREATE OR REPLACE VIEW dq.v_early_warning_alerts AS
SELECT
    ew_result_id,
    run_id,
    business_date,
    metric,
    actual_value,
    baseline_value,
    expected_low,
    expected_high,
    history_observation_count,
    severity,
    detected_at
FROM dq.early_warning_result
WHERE monitoring_status = 'FLAGGED';
