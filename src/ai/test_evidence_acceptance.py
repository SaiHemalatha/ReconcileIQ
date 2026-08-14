import hashlib
import json
from pathlib import Path

import psycopg2
import pytest

import src.ai.evidence_builder as evidence


DB = "dbname=reconcileiq user=hema"
RUN_ID = 12
ROLE = "reconcileiq_ai"


def fetchone(sql, params=()):
    with psycopg2.connect(DB) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()


def fetchall(sql, params=()):
    with psycopg2.connect(DB) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()


def assert_denied(sql):
    conn = psycopg2.connect(DB)
    try:
        with conn.cursor() as cur:
            cur.execute("SET ROLE reconcileiq_ai")
            with pytest.raises(psycopg2.errors.InsufficientPrivilege):
                cur.execute(sql)
    finally:
        conn.rollback()
        conn.close()


def test_phase13_evidence_acceptance(monkeypatch):
    source = Path("src/ai/evidence_builder.py").read_text().lower()

    for forbidden in (
        "meta.anomaly_ground_truth",
        "meta.anomaly_ground_truth_ref",
        "silver.transaction_baseline",
        "silver.settlement_baseline",
    ):
        assert forbidden not in source

    assert_denied("SELECT count(*) FROM meta.anomaly_ground_truth")
    assert_denied("SELECT count(*) FROM meta.anomaly_ground_truth_ref")
    assert_denied("SELECT count(*) FROM silver.transaction_baseline")
    assert_denied("SELECT count(*) FROM silver.settlement_baseline")
    assert_denied("SELECT count(*) FROM ai.ai_response_log")

    result = evidence.build_evidence_bundles(
        RUN_ID,
        DB,
        execution_role=ROLE,
    )

    assert result == {
        "candidate_bundles": 8013,
        "inserted_bundles": 0,
        "run_bundle_count": 8013,
    }

    scope_counts = dict(
        fetchall(
            """
            SELECT
                CASE
                    WHEN scope_description LIKE 'run_summary:%%'
                        THEN 'run_summary'
                    WHEN scope_description LIKE 'dq_rule:%%'
                        THEN 'dq_rule'
                    WHEN scope_description LIKE
                         'reconciliation_exception_case:%%'
                        THEN 'reconciliation_exception_case'
                    ELSE 'OTHER'
                END,
                count(*)
            FROM ai.evidence_bundle
            WHERE run_id=%s
            GROUP BY 1
            """,
            (RUN_ID,),
        )
    )

    assert scope_counts == {
        "run_summary": 1,
        "dq_rule": 12,
        "reconciliation_exception_case": 8000,
    }

    total, distinct_hashes, null_payloads = fetchone(
        """
        SELECT
            count(*),
            count(DISTINCT bundle_hash),
            count(*) FILTER (WHERE payload IS NULL)
        FROM ai.evidence_bundle
        WHERE run_id=%s
        """,
        (RUN_ID,),
    )

    assert (total, distinct_hashes, null_payloads) == (8013, 8013, 0)

    rows = fetchall(
        """
        SELECT bundle_hash, payload
        FROM ai.evidence_bundle
        WHERE run_id=%s
        ORDER BY evidence_bundle_id
        """,
        (RUN_ID,),
    )

    for stored_hash, payload in rows:
        canonical = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        )
        actual_hash = hashlib.sha256(
            canonical.encode("utf-8")
        ).hexdigest()
        assert actual_hash == stored_hash

    participant_total, exception_total = fetchone(
        """
        SELECT
            sum(jsonb_array_length(payload -> 'participants')),
            sum(jsonb_array_length(payload -> 'exceptions'))
        FROM ai.evidence_bundle
        WHERE run_id=%s
          AND scope_description LIKE
              'reconciliation_exception_case:%%'
        """,
        (RUN_ID,),
    )

    assert participant_total == 14000
    assert exception_total == 8000

    primary_counts = dict(
        fetchall(
            """
            SELECT
                payload #>> '{case,primary_status}',
                count(*)
            FROM ai.evidence_bundle
            WHERE run_id=%s
              AND scope_description LIKE
                  'reconciliation_exception_case:%%'
            GROUP BY 1
            """,
            (RUN_ID,),
        )
    )

    assert primary_counts == {
        "AMOUNT_MISMATCH": 1000,
        "DUPLICATE_SETTLEMENT": 1000,
        "DUPLICATE_TRANSACTION": 1000,
        "INVALID_REFERENCE": 500,
        "LATE_SETTLEMENT": 1000,
        "MISSING_SETTLEMENT": 1000,
        "ORPHAN_SETTLEMENT": 500,
        "PENDING_BEYOND_SLA": 1000,
        "SETTLEMENT_FAILED": 1000,
    }

    conn = psycopg2.connect(DB)
    try:
        with conn.cursor() as cur:
            with pytest.raises(
                psycopg2.errors.RaiseException,
                match="immutable",
            ):
                cur.execute(
                    """
                    UPDATE ai.evidence_bundle
                    SET scope_description = scope_description
                    WHERE evidence_bundle_id = (
                        SELECT min(evidence_bundle_id)
                        FROM ai.evidence_bundle
                        WHERE run_id=%s
                    )
                    """,
                    (RUN_ID,),
                )
    finally:
        conn.rollback()
        conn.close()

    before = fetchone(
        "SELECT count(*) FROM ai.evidence_bundle WHERE run_id=%s",
        (RUN_ID,),
    )[0]

    monkeypatch.setattr(
        evidence,
        "SCHEMA_VERSION",
        "rollback-test-version",
    )

    with pytest.raises(
        RuntimeError,
        match="FORCED_AI_EVIDENCE_ROLLBACK_TEST",
    ):
        evidence.build_evidence_bundles(
            RUN_ID,
            DB,
            execution_role=ROLE,
            fail_after="bundle_insert",
        )

    after = fetchone(
        "SELECT count(*) FROM ai.evidence_bundle WHERE run_id=%s",
        (RUN_ID,),
    )[0]

    assert after == before == 8013
