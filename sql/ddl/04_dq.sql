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
