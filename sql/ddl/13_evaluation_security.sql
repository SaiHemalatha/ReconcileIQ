GRANT USAGE ON SCHEMA meta, recon, ai
TO reconcileiq_eval;

GRANT SELECT ON
    meta.anomaly_ground_truth,
    meta.anomaly_ground_truth_ref
TO reconcileiq_eval;

GRANT SELECT ON
    recon.reconciliation_result,
    recon.reconciliation_participant
TO reconcileiq_eval;

GRANT SELECT ON
    ai.evidence_bundle
TO reconcileiq_eval;

REVOKE INSERT, UPDATE, DELETE ON
    meta.anomaly_ground_truth,
    meta.anomaly_ground_truth_ref,
    recon.reconciliation_result,
    recon.reconciliation_participant,
    ai.evidence_bundle
FROM reconcileiq_eval;

-- Phase 15 evaluator is intentionally narrow:
-- GT + persisted reconciliation + immutable AI evidence only.

REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA silver
FROM reconcileiq_eval;

REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA dq
FROM reconcileiq_eval;

REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA gold
FROM reconcileiq_eval;

REVOKE USAGE ON SCHEMA silver, dq, gold
FROM reconcileiq_eval;

REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER
ON ALL TABLES IN SCHEMA meta
FROM reconcileiq_eval;

REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER
ON ALL TABLES IN SCHEMA recon
FROM reconcileiq_eval;

REVOKE INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER
ON ALL TABLES IN SCHEMA ai
FROM reconcileiq_eval;

GRANT SELECT ON
    meta.anomaly_ground_truth,
    meta.anomaly_ground_truth_ref,
    recon.reconciliation_result,
    recon.reconciliation_participant,
    ai.evidence_bundle
TO reconcileiq_eval;
