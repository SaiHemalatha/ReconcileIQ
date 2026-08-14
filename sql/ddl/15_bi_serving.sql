-- ReconcileIQ Phase 17 — Power BI serving / semantic layer.
-- BI consumes trusted Gold only. No hidden GT, Silver, DQ, recon or AI sources.

CREATE INDEX IF NOT EXISTS ix_gold_fact_transaction_run_date
    ON gold.fact_transaction (run_id, transaction_date_key);

CREATE INDEX IF NOT EXISTS ix_gold_fact_settlement_run_date_status
    ON gold.fact_settlement (
        run_id,
        settlement_date_key,
        settlement_status_key
    );

CREATE INDEX IF NOT EXISTS ix_gold_fact_recon_case_run_status
    ON gold.fact_reconciliation_case (
        run_id,
        reconciliation_status_key
    );

CREATE INDEX IF NOT EXISTS ix_gold_fact_recon_exception_run_status
    ON gold.fact_reconciliation_exception (
        run_id,
        reconciliation_status_key,
        severity_key
    );

CREATE INDEX IF NOT EXISTS ix_gold_fact_dq_result_run_rule
    ON gold.fact_dq_result (run_id, dq_rule_key);

CREATE INDEX IF NOT EXISTS ix_gold_fact_early_warning_run
    ON gold.fact_early_warning (run_id);


CREATE OR REPLACE VIEW gold.v_bi_run_summary AS
WITH txn AS (
    SELECT
        run_id,
        sum(transaction_count)::bigint AS transaction_rows,
        sum(amount) AS transaction_amount
    FROM gold.fact_transaction
    GROUP BY run_id
),
stl AS (
    SELECT
        run_id,
        sum(settlement_count)::bigint AS settlement_rows,
        sum(settled_amount) AS settled_amount
    FROM gold.fact_settlement
    GROUP BY run_id
),
recon AS (
    SELECT
        run_id,
        sum(case_count)::bigint AS reconciliation_cases,
        sum(case_count) FILTER (WHERE is_matched)::bigint
            AS matched_cases,
        sum(case_count) FILTER (WHERE NOT is_matched)::bigint
            AS exception_cases,
        coalesce(
            sum(value_at_risk) FILTER (WHERE NOT is_matched),
            0
        ) AS exception_value_at_risk
    FROM gold.fact_reconciliation_case
    GROUP BY run_id
),
dq AS (
    SELECT
        run_id,
        sum(records_failed)::bigint AS dq_failed_records,
        count(*) FILTER (WHERE NOT pass_fail)::bigint
            AS dq_rules_failed
    FROM gold.fact_dq_result
    GROUP BY run_id
),
ew AS (
    SELECT
        run_id,
        count(*) FILTER (
            WHERE monitoring_status = 'FLAGGED'
        )::bigint AS flagged_early_warnings
    FROM gold.fact_early_warning
    GROUP BY run_id
)
SELECT
    p.run_id,
    d.full_date AS business_date,
    p.success_flag,
    p.duration_seconds,
    p.eligible_count,
    p.evaluated_count,
    p.deferred_within_sla_count,

    coalesce(txn.transaction_rows, 0) AS transaction_rows,
    coalesce(txn.transaction_amount, 0) AS transaction_amount,

    coalesce(stl.settlement_rows, 0) AS settlement_rows,
    coalesce(stl.settled_amount, 0) AS settled_amount,

    coalesce(recon.reconciliation_cases, 0)
        AS reconciliation_cases,
    coalesce(recon.matched_cases, 0) AS matched_cases,
    coalesce(recon.exception_cases, 0) AS exception_cases,

    CASE
        WHEN coalesce(recon.reconciliation_cases, 0) = 0
            THEN 0::numeric
        ELSE
            recon.exception_cases::numeric
            / recon.reconciliation_cases::numeric
    END AS exception_rate,

    coalesce(recon.exception_value_at_risk, 0)
        AS exception_value_at_risk,

    coalesce(dq.dq_failed_records, 0) AS dq_failed_records,
    coalesce(dq.dq_rules_failed, 0) AS dq_rules_failed,

    coalesce(ew.flagged_early_warnings, 0)
        AS flagged_early_warnings

FROM gold.fact_pipeline_run p
JOIN gold.dim_date d
  ON d.date_key = p.run_date_key
LEFT JOIN txn
  ON txn.run_id = p.run_id
LEFT JOIN stl
  ON stl.run_id = p.run_id
LEFT JOIN recon
  ON recon.run_id = p.run_id
LEFT JOIN dq
  ON dq.run_id = p.run_id
LEFT JOIN ew
  ON ew.run_id = p.run_id;


CREATE OR REPLACE VIEW gold.v_bi_reconciliation_status AS
SELECT
    f.run_id,
    d.full_date AS evaluation_date,
    s.status AS reconciliation_status,
    s.is_exception,
    t.txn_type AS transaction_type,
    sum(f.case_count)::bigint AS case_count,
    sum(f.value_at_risk) AS value_at_risk
FROM gold.fact_reconciliation_case f
JOIN gold.dim_date d
  ON d.date_key = f.evaluation_date_key
JOIN gold.dim_reconciliation_status s
  ON s.reconciliation_status_key =
     f.reconciliation_status_key
LEFT JOIN gold.dim_transaction_type t
  ON t.transaction_type_key = f.transaction_type_key
GROUP BY
    f.run_id,
    d.full_date,
    s.status,
    s.is_exception,
    t.txn_type;


CREATE OR REPLACE VIEW gold.v_bi_reconciliation_exception AS
SELECT
    f.run_id,
    d.full_date AS evaluation_date,
    s.status AS exception_type,
    sev.severity,
    sev.rank AS severity_rank,
    f.reconciliation_id,
    f.participant_row_count,
    f.excess_duplicate_count,
    f.exception_count
FROM gold.fact_reconciliation_exception f
JOIN gold.dim_date d
  ON d.date_key = f.evaluation_date_key
JOIN gold.dim_reconciliation_status s
  ON s.reconciliation_status_key =
     f.reconciliation_status_key
LEFT JOIN gold.dim_severity sev
  ON sev.severity_key = f.severity_key;


CREATE OR REPLACE VIEW gold.v_bi_dq_rule_performance AS
SELECT
    f.run_id,
    d.full_date AS business_date,
    r.rule_key,
    r.rule_name,
    r.dimension,
    r.target_dataset,
    sev.severity,
    sev.rank AS severity_rank,
    f.records_evaluated,
    f.records_failed,
    f.failure_rate,
    f.pass_fail
FROM gold.fact_dq_result f
JOIN gold.dim_date d
  ON d.date_key = f.business_date_key
JOIN gold.dim_dq_rule r
  ON r.dq_rule_key = f.dq_rule_key
LEFT JOIN gold.dim_severity sev
  ON sev.severity_key = f.severity_key;


CREATE OR REPLACE VIEW gold.v_bi_early_warning AS
SELECT
    f.run_id,
    d.full_date AS business_date,
    f.metric,
    f.monitoring_status,
    sev.severity,
    sev.rank AS severity_rank,
    f.actual_value,
    f.baseline_value,
    f.expected_low,
    f.expected_high,
    f.history_observation_count
FROM gold.fact_early_warning f
JOIN gold.dim_date d
  ON d.date_key = f.business_date_key
LEFT JOIN gold.dim_severity sev
  ON sev.severity_key = f.severity_key;


CREATE OR REPLACE VIEW gold.v_bi_transaction_daily AS
SELECT
    f.run_id,
    d.full_date AS transaction_date,
    d.year,
    d.quarter,
    d.month,
    d.month_name,
    t.txn_type AS transaction_type,
    ss.name AS source_system,
    sum(f.transaction_count)::bigint AS transaction_count,
    sum(f.amount) AS transaction_amount
FROM gold.fact_transaction f
JOIN gold.dim_date d
  ON d.date_key = f.transaction_date_key
LEFT JOIN gold.dim_transaction_type t
  ON t.transaction_type_key = f.transaction_type_key
LEFT JOIN gold.dim_source_system ss
  ON ss.source_system_key = f.source_system_key
GROUP BY
    f.run_id,
    d.full_date,
    d.year,
    d.quarter,
    d.month,
    d.month_name,
    t.txn_type,
    ss.name;


CREATE OR REPLACE VIEW gold.v_bi_settlement_daily AS
SELECT
    f.run_id,
    d.full_date AS settlement_date,
    d.year,
    d.quarter,
    d.month,
    d.month_name,
    st.settlement_status,
    ss.name AS source_system,
    sum(f.settlement_count)::bigint AS settlement_count,
    sum(f.original_amount) AS original_amount,
    sum(f.settled_amount) AS settled_amount,
    avg(f.settlement_lag_hours) AS avg_settlement_lag_hours,
    sum(f.settlement_count) FILTER (
        WHERE f.sla_compliant
    )::bigint AS sla_compliant_count,
    CASE
        WHEN sum(f.settlement_count) = 0
            THEN 0::numeric
        ELSE
            sum(f.settlement_count) FILTER (
                WHERE f.sla_compliant
            )::numeric
            / sum(f.settlement_count)::numeric
    END AS sla_compliance_rate
FROM gold.fact_settlement f
LEFT JOIN gold.dim_date d
  ON d.date_key = f.settlement_date_key
LEFT JOIN gold.dim_settlement_status st
  ON st.settlement_status_key = f.settlement_status_key
LEFT JOIN gold.dim_source_system ss
  ON ss.source_system_key = f.source_system_key
GROUP BY
    f.run_id,
    d.full_date,
    d.year,
    d.quarter,
    d.month,
    d.month_name,
    st.settlement_status,
    ss.name;


DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'reconcileiq_bi'
    ) THEN
        CREATE ROLE reconcileiq_bi NOLOGIN;
    END IF;
END
$$;

GRANT reconcileiq_bi TO hema;

GRANT USAGE ON SCHEMA gold
TO reconcileiq_bi;

REVOKE USAGE ON SCHEMA
    bronze,
    silver,
    dq,
    recon,
    meta,
    ai
FROM reconcileiq_bi;

REVOKE ALL PRIVILEGES
ON ALL TABLES IN SCHEMA gold
FROM reconcileiq_bi;

GRANT SELECT ON
    gold.v_bi_run_summary,
    gold.v_bi_reconciliation_status,
    gold.v_bi_reconciliation_exception,
    gold.v_bi_dq_rule_performance,
    gold.v_bi_early_warning,
    gold.v_bi_transaction_daily,
    gold.v_bi_settlement_daily
TO reconcileiq_bi;
