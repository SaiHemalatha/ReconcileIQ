DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'reconcileiq_gold'
    ) THEN
        CREATE ROLE reconcileiq_gold NOLOGIN;
    END IF;
END
$$;

GRANT reconcileiq_gold TO hema;

GRANT USAGE ON SCHEMA silver, dq, recon, meta, gold
TO reconcileiq_gold;

GRANT SELECT ON
    silver.transaction_working,
    silver.settlement_working
TO reconcileiq_gold;

GRANT SELECT ON
    dq.data_quality_rule,
    dq.data_quality_result,
    dq.early_warning_result
TO reconcileiq_gold;

GRANT SELECT ON
    recon.reconciliation_result,
    recon.reconciliation_exception,
    recon.reconciliation_exception_participant,
    recon.reconciliation_run
TO reconcileiq_gold;

GRANT SELECT ON
    meta.pipeline_run,
    meta.source_system
TO reconcileiq_gold;

GRANT SELECT, INSERT, UPDATE ON
    gold.dim_date,
    gold.dim_transaction_type,
    gold.dim_source_system,
    gold.dim_settlement_status,
    gold.dim_reconciliation_status,
    gold.dim_severity,
    gold.dim_dq_rule
TO reconcileiq_gold;

GRANT SELECT, INSERT, DELETE ON
    gold.fact_transaction,
    gold.fact_settlement,
    gold.fact_reconciliation_case,
    gold.fact_reconciliation_exception,
    gold.fact_dq_result,
    gold.fact_pipeline_run,
    gold.fact_early_warning
TO reconcileiq_gold;

GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA gold
TO reconcileiq_gold;

REVOKE ALL ON
    silver.transaction_baseline,
    silver.settlement_baseline
FROM reconcileiq_gold;

REVOKE ALL ON
    meta.anomaly_ground_truth,
    meta.anomaly_ground_truth_ref
FROM reconcileiq_gold;
