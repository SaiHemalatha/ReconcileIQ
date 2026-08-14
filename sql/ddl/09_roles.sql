-- ReconcileIQ — DDL 09: roles + grants (least privilege + ground-truth isolation)
-- NOLOGIN group/capability roles model the intended production boundary.
-- Development continues as the owner (hema); security is validated by SET ROLE into these.

-- 1) Create roles idempotently (DO block: CREATE ROLE has no IF NOT EXISTS).
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'reconcileiq_etl')      THEN CREATE ROLE reconcileiq_etl      NOLOGIN; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'reconcileiq_injector') THEN CREATE ROLE reconcileiq_injector NOLOGIN; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'reconcileiq_eval')     THEN CREATE ROLE reconcileiq_eval     NOLOGIN; END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'reconcileiq_readonly') THEN CREATE ROLE reconcileiq_readonly NOLOGIN; END IF;
END$$;

-- 2) Schema usage (needed before any table grant takes effect).
GRANT USAGE ON SCHEMA bronze, silver, dq, recon, gold, meta, ai TO reconcileiq_etl;
GRANT USAGE ON SCHEMA silver, dq, recon, meta                     TO reconcileiq_injector;
GRANT USAGE ON SCHEMA silver, dq, recon, gold, meta               TO reconcileiq_eval;
GRANT USAGE ON SCHEMA gold, dq, recon                              TO reconcileiq_readonly;

-- 3) ETL: read/write across the pipeline layers it builds...
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA bronze, silver, dq, recon, gold TO reconcileiq_etl;
-- ETL reads run/config metadata — ONLY the non-ground-truth meta tables (enumerated explicitly,
-- NOT "ALL TABLES IN SCHEMA meta", which would sweep in the ground-truth tables).
GRANT SELECT, INSERT, UPDATE ON
    meta.pipeline_run, meta.pipeline_stage_run, meta.config_snapshot, meta.source_system
    TO reconcileiq_etl;

-- 4) Injector: writes defected working feeds AND ground truth, but cannot READ ground truth.
GRANT SELECT ON ALL TABLES IN SCHEMA silver TO reconcileiq_injector;   -- reads baseline to derive defects
GRANT INSERT, UPDATE ON silver.transaction_working, silver.settlement_working TO reconcileiq_injector;
GRANT INSERT ON meta.anomaly_ground_truth, meta.anomaly_ground_truth_ref TO reconcileiq_injector;  -- write-only

-- 5) Eval: reads ground truth PLUS the detected evidence, to compute precision/recall.
GRANT SELECT ON ALL TABLES IN SCHEMA dq, recon, gold TO reconcileiq_eval;
GRANT SELECT ON meta.anomaly_ground_truth, meta.anomaly_ground_truth_ref TO reconcileiq_eval;
GRANT SELECT ON meta.pipeline_run, meta.pipeline_stage_run TO reconcileiq_eval;

-- 6) Read-only (AI / Streamlit): SELECT on gold + curated dq/recon only. NEVER ground truth, no writes.
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO reconcileiq_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA dq, recon TO reconcileiq_readonly;
-- (No USAGE on meta -> cannot even reach anomaly_ground_truth. Narrow HITL EXECUTE added later.)

-- 7) DEFENSIVE ground-truth isolation: guarantee NO role but eval can SELECT ground truth,
--    even if a broad grant is ever re-applied. Revoking a non-existent grant is a safe no-op.
REVOKE SELECT ON meta.anomaly_ground_truth, meta.anomaly_ground_truth_ref
    FROM reconcileiq_etl, reconcileiq_injector, reconcileiq_readonly;

-- 8) Default privileges for FUTURE tables created by the owner in each schema.
ALTER DEFAULT PRIVILEGES IN SCHEMA gold  GRANT SELECT ON TABLES TO reconcileiq_readonly, reconcileiq_eval;
ALTER DEFAULT PRIVILEGES IN SCHEMA dq    GRANT SELECT ON TABLES TO reconcileiq_readonly, reconcileiq_eval;
ALTER DEFAULT PRIVILEGES IN SCHEMA recon GRANT SELECT ON TABLES TO reconcileiq_readonly, reconcileiq_eval;

-- Phase 9 preflight: least-privilege read access to immutable Silver baselines
GRANT USAGE ON SCHEMA silver TO reconcileiq_readonly;
GRANT SELECT ON silver.transaction_baseline, silver.settlement_baseline TO reconcileiq_readonly;


-- Phase 9 Piece 3: least-privilege injector additions for sql/ddl/09_roles.sql
-- Preserve the locked rule: reconcileiq_injector may WRITE GT but may NOT SELECT GT.

-- Working feeds: read/apply defects + atomic same-run cleanup.
GRANT SELECT, INSERT, DELETE ON silver.transaction_working TO reconcileiq_injector;
GRANT SELECT, INSERT, UPDATE, DELETE ON silver.settlement_working TO reconcileiq_injector;

-- Ground truth remains write-only to injector.
GRANT INSERT ON meta.anomaly_ground_truth, meta.anomaly_ground_truth_ref TO reconcileiq_injector;
REVOKE SELECT ON meta.anomaly_ground_truth, meta.anomaly_ground_truth_ref FROM reconcileiq_injector;
REVOKE DELETE ON meta.anomaly_ground_truth, meta.anomaly_ground_truth_ref FROM reconcileiq_injector;

-- Identity sequences required by INSERT ... RETURNING on generated bigint identities.
GRANT USAGE, SELECT ON SEQUENCE silver.transaction_working_txn_row_id_seq TO reconcileiq_injector;
GRANT USAGE, SELECT ON SEQUENCE silver.settlement_working_stl_row_id_seq TO reconcileiq_injector;
GRANT USAGE, SELECT ON SEQUENCE meta.anomaly_ground_truth_ground_truth_id_seq TO reconcileiq_injector;
GRANT USAGE, SELECT ON SEQUENCE meta.anomaly_ground_truth_ref_ref_id_seq TO reconcileiq_injector;

-- Narrow same-run GT cleanup without exposing GT rows to the injector role.
CREATE OR REPLACE FUNCTION meta.cleanup_anomaly_ground_truth_run(p_run_id bigint)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, meta
AS $$
BEGIN
    DELETE FROM meta.anomaly_ground_truth_ref r
    USING meta.anomaly_ground_truth g
    WHERE r.ground_truth_id = g.ground_truth_id
      AND g.run_id = p_run_id;

    DELETE FROM meta.anomaly_ground_truth g
    WHERE g.run_id = p_run_id;
END;
$$;

REVOKE ALL ON FUNCTION meta.cleanup_anomaly_ground_truth_run(bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION meta.cleanup_anomaly_ground_truth_run(bigint) TO reconcileiq_injector;

-- Phase 9 Piece 3: narrow GT insert helper.
-- Returns generated ground_truth_id without granting injector SELECT on GT.
CREATE OR REPLACE FUNCTION meta.insert_anomaly_ground_truth(
    p_run_id bigint,
    p_anomaly_type text,
    p_injection_action text,
    p_business_case_id text
)
RETURNS bigint
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, meta
AS $$
DECLARE
    v_ground_truth_id bigint;
BEGIN
    INSERT INTO meta.anomaly_ground_truth
        (run_id, anomaly_type, injection_action, business_case_id, injected_at)
    VALUES
        (p_run_id, p_anomaly_type, p_injection_action, p_business_case_id, now())
    RETURNING ground_truth_id INTO v_ground_truth_id;

    RETURN v_ground_truth_id;
END;
$$;

REVOKE ALL ON FUNCTION meta.insert_anomaly_ground_truth(bigint, text, text, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION meta.insert_anomaly_ground_truth(bigint, text, text, text)
TO reconcileiq_injector;

-- ============================================================================
-- Phase 10: Data Quality execution role
-- ============================================================================
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_roles WHERE rolname = 'reconcileiq_dq'
    ) THEN
        CREATE ROLE reconcileiq_dq NOLOGIN;
    END IF;
END$$;

-- Development owner may SET ROLE to prove least-privilege execution.
GRANT reconcileiq_dq TO hema;

GRANT USAGE ON SCHEMA silver, dq, meta TO reconcileiq_dq;

-- Production DQ consumes only run-scoped working feeds.
GRANT SELECT ON
    silver.transaction_working,
    silver.settlement_working
TO reconcileiq_dq;

-- Rule registry + DQ history/results.
GRANT SELECT ON dq.data_quality_rule TO reconcileiq_dq;

GRANT SELECT, INSERT, UPDATE, DELETE ON
    dq.data_quality_result,
    dq.data_quality_exception,
    dq.early_warning_result
TO reconcileiq_dq;

-- Run/config lineage and stage-attempt lineage.
GRANT SELECT ON
    meta.pipeline_run,
    meta.config_snapshot
TO reconcileiq_dq;

GRANT SELECT, INSERT, UPDATE ON
    meta.pipeline_stage_run
TO reconcileiq_dq;

-- Identity sequences used by DQ output/stage inserts.
GRANT USAGE, SELECT ON SEQUENCE
    dq.data_quality_result_result_id_seq,
    dq.data_quality_exception_exception_id_seq,
    dq.early_warning_result_ew_result_id_seq,
    meta.pipeline_stage_run_stage_run_id_seq
TO reconcileiq_dq;

-- Hard security boundary: DQ must never see hidden ground truth.
REVOKE ALL ON
    meta.anomaly_ground_truth,
    meta.anomaly_ground_truth_ref
FROM reconcileiq_dq;


-- Phase 10 refinement: pipeline-stage lineage is owned by orchestration,
-- not directly by the DQ worker capability role.
REVOKE INSERT, UPDATE ON meta.pipeline_stage_run FROM reconcileiq_dq;

REVOKE USAGE, SELECT ON SEQUENCE
    meta.pipeline_stage_run_stage_run_id_seq
FROM reconcileiq_dq;

-- ================================================================
-- Phase 11: Reconciliation execution role
-- Reads only run-scoped Silver working feeds and writes recon outputs.
-- Hidden ground truth and immutable Silver baselines remain inaccessible.
-- Pipeline stage-attempt lineage is owned by the outer orchestrator.
-- ================================================================

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_roles
        WHERE rolname = 'reconcileiq_recon'
    ) THEN
        CREATE ROLE reconcileiq_recon NOLOGIN;
    END IF;
END
$$;

-- Development owner may SET ROLE to prove least-privilege execution.
GRANT reconcileiq_recon TO hema;

GRANT USAGE ON SCHEMA silver, recon, meta
TO reconcileiq_recon;

-- Production reconciliation consumes only defected run-scoped feeds.
GRANT SELECT ON
    silver.transaction_working,
    silver.settlement_working
TO reconcileiq_recon;

-- Run/config lineage required to validate the correct config version.
GRANT SELECT ON
    meta.pipeline_run,
    meta.config_snapshot
TO reconcileiq_recon;

-- Reconciliation output ownership.
GRANT SELECT, INSERT, UPDATE, DELETE ON
    recon.reconciliation_run,
    recon.reconciliation_result,
    recon.reconciliation_participant,
    recon.reconciliation_exception,
    recon.reconciliation_exception_participant
TO reconcileiq_recon;

-- Identity sequences used by reconciliation output inserts.
GRANT USAGE, SELECT ON SEQUENCE
    recon.reconciliation_run_reconciliation_run_id_seq,
    recon.reconciliation_result_reconciliation_id_seq,
    recon.reconciliation_participant_participant_id_seq,
    recon.reconciliation_exception_recon_exception_id_seq
TO reconcileiq_recon;

-- Stage-attempt lineage stays with the existing outer orchestrator.
REVOKE INSERT, UPDATE, DELETE
ON meta.pipeline_stage_run
FROM reconcileiq_recon;

-- Hard security boundary: production reconciliation must never read GT.
REVOKE ALL ON
    meta.anomaly_ground_truth,
    meta.anomaly_ground_truth_ref
FROM reconcileiq_recon;

-- Immutable baseline is deliberately outside the recon execution contract.
REVOKE ALL ON
    silver.transaction_baseline,
    silver.settlement_baseline
FROM reconcileiq_recon;

-- Phase 11 reconciliation uses transaction-local TEMP work tables for
-- set-based case construction. No persistent object creation is permitted.
GRANT TEMPORARY ON DATABASE reconcileiq TO reconcileiq_recon;
