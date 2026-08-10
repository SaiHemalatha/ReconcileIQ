-- ReconcileIQ — DDL 08: ai (AI artifacts + human-in-the-loop rule review)

-- Immutable snapshot of the EXACT non-secret evidence a model was given, for reproducibility/audit.
CREATE TABLE IF NOT EXISTS ai.evidence_bundle (
    evidence_bundle_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    bundle_hash        TEXT     NOT NULL,            -- hash of payload (integrity/dedup)
    run_id             BIGINT,                        -- scope: which run (nullable for cross-run scope)
    business_date      DATE,                          -- scope: which date
    scope_description  TEXT     NOT NULL,             -- human-readable scope of the bundle
    payload            JSONB    NOT NULL,             -- the exact structured evidence given to the model
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_evidence_bundle_hash UNIQUE (bundle_hash)
);

-- Every AI response, referencing the immutable bundle it was grounded on. No secrets stored.
CREATE TABLE IF NOT EXISTS ai.ai_response_log (
    response_id        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    evidence_bundle_id BIGINT   NOT NULL REFERENCES ai.evidence_bundle(evidence_bundle_id),
    task_type          TEXT     NOT NULL,             -- dq_investigation|recon_root_cause|exec_summary|rule_recommendation
    model_name         TEXT     NOT NULL,
    model_version      TEXT,
    question           TEXT,
    response           TEXT     NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- AI-proposed DQ rules awaiting human review. Proposing NEVER activates anything.
CREATE TABLE IF NOT EXISTS ai.rule_recommendation (
    recommendation_id  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    evidence_bundle_id BIGINT   REFERENCES ai.evidence_bundle(evidence_bundle_id),
    target_dataset     TEXT     NOT NULL,
    target_column      TEXT,
    proposed_dimension TEXT     NOT NULL,
    proposed_rule      TEXT     NOT NULL,             -- human-readable proposed check
    rationale          TEXT,
    status             TEXT     NOT NULL DEFAULT 'PROPOSED',   -- PROPOSED|APPROVED|REJECTED
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT ck_rule_rec_status CHECK (status IN ('PROPOSED','APPROVED','REJECTED'))
);

-- The human decision log (the narrow HITL write path writes here). Approval records intent ONLY —
-- it does NOT modify live DQ config; promotion to an active rule is a separate manual step.
CREATE TABLE IF NOT EXISTS ai.rule_recommendation_review (
    review_id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    recommendation_id BIGINT   NOT NULL REFERENCES ai.rule_recommendation(recommendation_id),
    decision          TEXT     NOT NULL,              -- APPROVED | REJECTED
    reviewer          TEXT     NOT NULL,
    notes             TEXT,
    reviewed_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT ck_rule_review_decision CHECK (decision IN ('APPROVED','REJECTED'))
);
