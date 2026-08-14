DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'reconcileiq_ai'
    ) THEN
        CREATE ROLE reconcileiq_ai NOLOGIN;
    END IF;
END
$$;

GRANT reconcileiq_ai TO hema;

GRANT USAGE ON SCHEMA gold, dq, recon, meta, ai
TO reconcileiq_ai;

GRANT SELECT ON
    gold.fact_reconciliation_case,
    gold.dim_reconciliation_status,
    gold.fact_dq_result,
    gold.dim_dq_rule,
    gold.fact_early_warning,
    gold.fact_pipeline_run
TO reconcileiq_ai;

GRANT SELECT ON
    dq.data_quality_result,
    dq.data_quality_rule
TO reconcileiq_ai;

GRANT SELECT ON
    recon.reconciliation_result,
    recon.reconciliation_exception,
    recon.reconciliation_participant,
    recon.reconciliation_exception_participant
TO reconcileiq_ai;

GRANT SELECT ON
    meta.pipeline_run
TO reconcileiq_ai;

GRANT SELECT, INSERT ON ai.evidence_bundle
TO reconcileiq_ai;

GRANT USAGE, SELECT ON SEQUENCE ai.evidence_bundle_evidence_bundle_id_seq
TO reconcileiq_ai;

REVOKE ALL ON
    meta.anomaly_ground_truth,
    meta.anomaly_ground_truth_ref,
    silver.transaction_baseline,
    silver.settlement_baseline
FROM reconcileiq_ai;

REVOKE ALL ON
    ai.ai_response_log,
    ai.rule_recommendation,
    ai.rule_recommendation_review
FROM reconcileiq_ai;

CREATE OR REPLACE FUNCTION ai.prevent_evidence_bundle_mutation()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION
        'ai.evidence_bundle is immutable; UPDATE and DELETE are prohibited';
END;
$$;

DROP TRIGGER IF EXISTS trg_evidence_bundle_immutable
ON ai.evidence_bundle;

CREATE TRIGGER trg_evidence_bundle_immutable
BEFORE UPDATE OR DELETE
ON ai.evidence_bundle
FOR EACH ROW
EXECUTE FUNCTION ai.prevent_evidence_bundle_mutation();
