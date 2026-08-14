DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'reconcileiq_copilot'
    ) THEN
        CREATE ROLE reconcileiq_copilot NOLOGIN;
    END IF;
END
$$;

GRANT reconcileiq_copilot TO hema;

GRANT USAGE ON SCHEMA ai
TO reconcileiq_copilot;

GRANT SELECT ON
    ai.evidence_bundle
TO reconcileiq_copilot;

GRANT INSERT ON
    ai.ai_response_log,
    ai.rule_recommendation
TO reconcileiq_copilot;

GRANT SELECT (response_id)
ON ai.ai_response_log
TO reconcileiq_copilot;

GRANT SELECT (recommendation_id)
ON ai.rule_recommendation
TO reconcileiq_copilot;

DO $$
DECLARE
    response_seq text;
    recommendation_seq text;
BEGIN
    response_seq :=
        pg_get_serial_sequence(
            'ai.ai_response_log',
            'response_id'
        );

    recommendation_seq :=
        pg_get_serial_sequence(
            'ai.rule_recommendation',
            'recommendation_id'
        );

    EXECUTE format(
        'GRANT USAGE, SELECT ON SEQUENCE %s TO reconcileiq_copilot',
        response_seq
    );

    EXECUTE format(
        'GRANT USAGE, SELECT ON SEQUENCE %s TO reconcileiq_copilot',
        recommendation_seq
    );
END
$$;

REVOKE UPDATE, DELETE ON
    ai.ai_response_log,
    ai.rule_recommendation
FROM reconcileiq_copilot;

REVOKE ALL ON
    ai.rule_recommendation_review
FROM reconcileiq_copilot;

REVOKE ALL ON
    meta.anomaly_ground_truth,
    meta.anomaly_ground_truth_ref,
    silver.transaction_baseline,
    silver.settlement_baseline,
    silver.transaction_working,
    silver.settlement_working,
    dq.data_quality_rule,
    dq.data_quality_result,
    dq.early_warning_result,
    recon.reconciliation_result,
    recon.reconciliation_exception,
    recon.reconciliation_participant,
    recon.reconciliation_exception_participant,
    gold.fact_reconciliation_case,
    gold.fact_reconciliation_exception,
    gold.fact_dq_result,
    gold.fact_pipeline_run,
    gold.fact_early_warning
FROM reconcileiq_copilot;

CREATE OR REPLACE FUNCTION ai.enforce_proposed_rule_recommendation()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.status IS DISTINCT FROM 'PROPOSED' THEN
        RAISE EXCEPTION
            'AI rule recommendations must be inserted as PROPOSED';
    END IF;

    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS trg_rule_recommendation_proposed
ON ai.rule_recommendation;

CREATE TRIGGER trg_rule_recommendation_proposed
BEFORE INSERT
ON ai.rule_recommendation
FOR EACH ROW
EXECUTE FUNCTION ai.enforce_proposed_rule_recommendation();

GRANT EXECUTE ON FUNCTION
    ai.enforce_proposed_rule_recommendation()
TO reconcileiq_copilot;
