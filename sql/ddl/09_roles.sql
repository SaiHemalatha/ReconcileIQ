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
