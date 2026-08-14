DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'reconcileiq_streamlit'
    ) THEN
        CREATE ROLE reconcileiq_streamlit NOLOGIN;
    END IF;
END
$$;

GRANT reconcileiq_streamlit TO hema;

GRANT USAGE ON SCHEMA gold, dq, recon, ai
TO reconcileiq_streamlit;

GRANT SELECT ON
    gold.dim_date,
    gold.dim_transaction_type,
    gold.dim_source_system,
    gold.dim_settlement_status,
    gold.dim_reconciliation_status,
    gold.dim_severity,
    gold.dim_dq_rule,
    gold.fact_transaction,
    gold.fact_settlement,
    gold.fact_reconciliation_case,
    gold.fact_reconciliation_exception,
    gold.fact_dq_result,
    gold.fact_pipeline_run,
    gold.fact_early_warning
TO reconcileiq_streamlit;

GRANT SELECT ON
    dq.data_quality_rule,
    dq.data_quality_result,
    dq.early_warning_result
TO reconcileiq_streamlit;

GRANT SELECT ON
    recon.reconciliation_result,
    recon.reconciliation_exception,
    recon.reconciliation_participant,
    recon.reconciliation_exception_participant
TO reconcileiq_streamlit;

GRANT SELECT ON
    ai.evidence_bundle
TO reconcileiq_streamlit;

REVOKE USAGE ON SCHEMA silver, meta
FROM reconcileiq_streamlit;

REVOKE ALL ON
    silver.transaction_baseline,
    silver.settlement_baseline,
    silver.transaction_working,
    silver.settlement_working,
    meta.anomaly_ground_truth,
    meta.anomaly_ground_truth_ref
FROM reconcileiq_streamlit;

REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER
ON ALL TABLES IN SCHEMA gold
FROM reconcileiq_streamlit;

REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER
ON ALL TABLES IN SCHEMA dq
FROM reconcileiq_streamlit;

REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER
ON ALL TABLES IN SCHEMA recon
FROM reconcileiq_streamlit;

REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER
ON ALL TABLES IN SCHEMA ai
FROM reconcileiq_streamlit;
