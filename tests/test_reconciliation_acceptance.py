"""
ReconcileIQ Phase 11 — Reconciliation acceptance test.

Requires:
    RECONCILEIQ_RECON_RUN_ID=<Scenario A run_id>
"""

from __future__ import annotations

import os
from pathlib import Path

import psycopg2
import pytest

from src.pipeline.run_reconciliation_stage import (
    run_reconciliation_pipeline_stage,
)


DB_DSN = os.getenv(
    "RECONCILEIQ_DB_DSN",
    "dbname=reconcileiq user=hema",
)

EXPECTED_TXN_WORKING = 1_030_493
EXPECTED_STL_WORKING = 806_760

EXPECTED_RESULTS = 806_760
EXPECTED_MATCHED = 798_760
EXPECTED_EXCEPTION_CASES = 8_000
EXPECTED_PARTICIPANTS = 1_613_520
EXPECTED_EXCEPTION_ROWS = 8_000
EXPECTED_BRIDGE_ROWS = 14_000

EXPECTED_STATUS_COUNTS = {
    "MATCHED": 798_760,
    "DUPLICATE_TRANSACTION": 1_000,
    "DUPLICATE_SETTLEMENT": 1_000,
    "AMOUNT_MISMATCH": 1_000,
    "LATE_SETTLEMENT": 1_000,
    "SETTLEMENT_FAILED": 1_000,
    "PENDING_BEYOND_SLA": 1_000,
    "MISSING_SETTLEMENT": 1_000,
    "INVALID_REFERENCE": 500,
    "ORPHAN_SETTLEMENT": 500,
}

EXPECTED_EXCEPTION_COUNTS = {
    key: value
    for key, value in EXPECTED_STATUS_COUNTS.items()
    if key != "MATCHED"
}


def run_id() -> int:
    raw = os.getenv("RECONCILEIQ_RECON_RUN_ID")

    if not raw:
        pytest.fail(
            "RECONCILEIQ_RECON_RUN_ID is required"
        )

    return int(raw)


def connect():
    return psycopg2.connect(DB_DSN)


def working_counts(rid: int) -> tuple[int, int]:
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    (
                        SELECT COUNT(*)
                        FROM silver.transaction_working
                        WHERE run_id = %s
                    ),
                    (
                        SELECT COUNT(*)
                        FROM silver.settlement_working
                        WHERE run_id = %s
                    )
                """,
                (rid, rid),
            )

            return tuple(
                int(x)
                for x in cur.fetchone()
            )


def pipeline_status(rid: int) -> str:
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT status
                FROM meta.pipeline_run
                WHERE run_id = %s
                """,
                (rid,),
            )

            return cur.fetchone()[0]


def max_attempt(rid: int) -> int:
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COALESCE(
                    MAX(attempt_number),
                    0
                )
                FROM meta.pipeline_stage_run
                WHERE run_id = %s
                  AND stage_name = 'reconciliation'
                """,
                (rid,),
            )

            return int(cur.fetchone()[0])


def logical_signature(rid: int) -> tuple:
    with connect() as conn:
        with conn.cursor() as cur:

            cur.execute(
                """
                SELECT
                    COUNT(*),
                    bit_xor(
                        hashtextextended(
                            COALESCE(transaction_id, '')
                            || '|' ||
                            COALESCE(settlement_id, '')
                            || '|' ||
                            primary_status
                            || '|' ||
                            value_at_risk::text,
                            0
                        )
                    )
                FROM recon.reconciliation_result
                WHERE run_id = %s
                """,
                (rid,),
            )
            results = cur.fetchone()

            cur.execute(
                """
                SELECT
                    COUNT(*),
                    bit_xor(
                        hashtextextended(
                            COALESCE(
                                r.transaction_id,
                                ''
                            )
                            || '|' ||
                            COALESCE(
                                r.settlement_id,
                                ''
                            )
                            || '|' ||
                            r.primary_status
                            || '|' ||
                            p.feed_type
                            || '|' ||
                            p.working_row_id::text
                            || '|' ||
                            COALESCE(
                                p.business_id,
                                ''
                            ),
                            0
                        )
                    )
                FROM recon.reconciliation_participant p
                JOIN recon.reconciliation_result r
                  ON r.reconciliation_id =
                     p.reconciliation_id
                WHERE r.run_id = %s
                """,
                (rid,),
            )
            participants = cur.fetchone()

            cur.execute(
                """
                SELECT
                    COUNT(*),
                    bit_xor(
                        hashtextextended(
                            COALESCE(
                                r.transaction_id,
                                ''
                            )
                            || '|' ||
                            COALESCE(
                                r.settlement_id,
                                ''
                            )
                            || '|' ||
                            e.exception_type
                            || '|' ||
                            e.severity_snapshot,
                            0
                        )
                    )
                FROM recon.reconciliation_exception e
                JOIN recon.reconciliation_result r
                  ON r.reconciliation_id =
                     e.reconciliation_id
                WHERE e.run_id = %s
                """,
                (rid,),
            )
            exceptions = cur.fetchone()

            cur.execute(
                """
                SELECT COUNT(*)
                FROM
                    recon.reconciliation_exception_participant ep
                JOIN recon.reconciliation_exception e
                  ON e.recon_exception_id =
                     ep.recon_exception_id
                WHERE e.run_id = %s
                """,
                (rid,),
            )
            bridges = cur.fetchone()[0]

            cur.execute(
                """
                SELECT
                    eligible_count,
                    evaluated_count,
                    deferred_within_sla_count,
                    matched_count,
                    exception_count,
                    status
                FROM recon.reconciliation_run
                WHERE run_id = %s
                """,
                (rid,),
            )
            summary = cur.fetchone()

    return (
        results,
        participants,
        exceptions,
        bridges,
        summary,
    )


def assert_security() -> None:
    conn = connect()

    try:
        with conn.cursor() as cur:
            cur.execute("BEGIN")
            cur.execute(
                "SET ROLE reconcileiq_recon"
            )

            cur.execute("SELECT current_role")
            assert (
                cur.fetchone()[0]
                == "reconcileiq_recon"
            )

            cur.execute(
                """
                SELECT
                    has_table_privilege(
                        current_role,
                        'silver.transaction_working',
                        'SELECT'
                    ),
                    has_table_privilege(
                        current_role,
                        'silver.settlement_working',
                        'SELECT'
                    ),
                    has_table_privilege(
                        current_role,
                        'meta.anomaly_ground_truth',
                        'SELECT'
                    ),
                    has_table_privilege(
                        current_role,
                        'meta.anomaly_ground_truth_ref',
                        'SELECT'
                    ),
                    has_table_privilege(
                        current_role,
                        'silver.transaction_baseline',
                        'SELECT'
                    ),
                    has_table_privilege(
                        current_role,
                        'silver.settlement_baseline',
                        'SELECT'
                    )
                """
            )

            (
                txn_working,
                stl_working,
                gt,
                gt_refs,
                txn_baseline,
                stl_baseline,
            ) = cur.fetchone()

            assert txn_working is True
            assert stl_working is True
            assert gt is False
            assert gt_refs is False
            assert txn_baseline is False
            assert stl_baseline is False

            cur.execute("ROLLBACK")

    finally:
        conn.close()


def assert_no_production_gt_reference() -> None:
    root = Path(__file__).resolve().parents[1]

    paths = [
        root / "src" / "recon"
        / "reconciliation_engine.py",
        root / "src" / "pipeline"
        / "run_reconciliation_stage.py",
    ]

    for path in paths:
        text = path.read_text(
            encoding="utf-8"
        )

        assert (
            "anomaly_ground_truth"
            not in text
        ), path


def assert_material_output(rid: int) -> None:
    with connect() as conn:
        with conn.cursor() as cur:

            cur.execute(
                """
                SELECT
                    eligible_count,
                    evaluated_count,
                    deferred_within_sla_count,
                    matched_count,
                    exception_count,
                    status
                FROM recon.reconciliation_run
                WHERE run_id = %s
                """,
                (rid,),
            )

            assert cur.fetchone() == (
                EXPECTED_RESULTS,
                EXPECTED_RESULTS,
                0,
                EXPECTED_MATCHED,
                EXPECTED_EXCEPTION_CASES,
                "SUCCESS",
            )

            cur.execute(
                """
                SELECT
                    primary_status,
                    COUNT(*)
                FROM recon.reconciliation_result
                WHERE run_id = %s
                GROUP BY primary_status
                """,
                (rid,),
            )

            assert dict(
                cur.fetchall()
            ) == EXPECTED_STATUS_COUNTS

            cur.execute(
                """
                SELECT
                    exception_type,
                    COUNT(*)
                FROM recon.reconciliation_exception
                WHERE run_id = %s
                GROUP BY exception_type
                """,
                (rid,),
            )

            assert dict(
                cur.fetchall()
            ) == EXPECTED_EXCEPTION_COUNTS

            cur.execute(
                """
                SELECT COUNT(*)
                FROM recon.reconciliation_participant p
                JOIN recon.reconciliation_result r
                  ON r.reconciliation_id =
                     p.reconciliation_id
                WHERE r.run_id = %s
                """,
                (rid,),
            )

            assert (
                cur.fetchone()[0]
                == EXPECTED_PARTICIPANTS
            )

            cur.execute(
                """
                SELECT COUNT(*)
                FROM recon.reconciliation_exception
                WHERE run_id = %s
                """,
                (rid,),
            )

            assert (
                cur.fetchone()[0]
                == EXPECTED_EXCEPTION_ROWS
            )

            cur.execute(
                """
                SELECT COUNT(*)
                FROM
                    recon.reconciliation_exception_participant ep
                JOIN recon.reconciliation_exception e
                  ON e.recon_exception_id =
                     ep.recon_exception_id
                WHERE e.run_id = %s
                """,
                (rid,),
            )

            assert (
                cur.fetchone()[0]
                == EXPECTED_BRIDGE_ROWS
            )

            cur.execute(
                """
                SELECT COUNT(*)
                FROM recon.reconciliation_result r
                LEFT JOIN recon.reconciliation_exception e
                  ON e.reconciliation_id =
                     r.reconciliation_id
                WHERE
                    r.run_id = %s
                    AND r.primary_status = 'MATCHED'
                    AND e.recon_exception_id
                        IS NOT NULL
                """,
                (rid,),
            )

            assert cur.fetchone()[0] == 0

            cur.execute(
                """
                SELECT COUNT(*)
                FROM recon.reconciliation_result r
                LEFT JOIN recon.reconciliation_exception e
                  ON e.reconciliation_id =
                     r.reconciliation_id
                 AND e.exception_type =
                     r.primary_status
                WHERE
                    r.run_id = %s
                    AND r.primary_status <> 'MATCHED'
                    AND e.recon_exception_id IS NULL
                """,
                (rid,),
            )

            assert cur.fetchone()[0] == 0

            cur.execute(
                """
                SELECT COUNT(*)
                FROM recon.reconciliation_exception e
                JOIN recon.reconciliation_result r
                  ON r.reconciliation_id =
                     e.reconciliation_id
                WHERE
                    e.run_id = %s
                    AND e.run_id <> r.run_id
                """,
                (rid,),
            )

            assert cur.fetchone()[0] == 0

            cur.execute(
                """
                SELECT COUNT(*)
                FROM recon.reconciliation_result
                WHERE
                    run_id = %s
                    AND value_at_risk < 0
                """,
                (rid,),
            )

            assert cur.fetchone()[0] == 0

            cur.execute(
                """
                SELECT COUNT(*)
                FROM recon.reconciliation_result
                WHERE
                    run_id = %s
                    AND primary_status = 'MATCHED'
                    AND value_at_risk <> 0
                """,
                (rid,),
            )

            assert cur.fetchone()[0] == 0


def test_phase11_reconciliation_acceptance():
    rid = run_id()

    before_working = working_counts(rid)
    before_pipeline_status = pipeline_status(rid)
    start_attempt = max_attempt(rid)

    assert before_working == (
        EXPECTED_TXN_WORKING,
        EXPECTED_STL_WORKING,
    )

    assert_security()
    assert_no_production_gt_reference()
    assert_material_output(rid)

    signature_before = logical_signature(
        rid
    )

    run_reconciliation_pipeline_stage(
        rid
    )

    assert_material_output(rid)

    signature_after_retry = (
        logical_signature(rid)
    )

    assert (
        signature_after_retry
        == signature_before
    )

    with pytest.raises(RuntimeError):
        run_reconciliation_pipeline_stage(
            rid,
            fail_after_step="results",
        )

    signature_after_failure = (
        logical_signature(rid)
    )

    assert (
        signature_after_failure
        == signature_after_retry
    )

    assert working_counts(rid) == (
        EXPECTED_TXN_WORKING,
        EXPECTED_STL_WORKING,
    )

    assert (
        pipeline_status(rid)
        == before_pipeline_status
    )

    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT status
                FROM meta.pipeline_stage_run
                WHERE run_id = %s
                  AND stage_name =
                      'reconciliation'
                  AND attempt_number > %s
                ORDER BY attempt_number
                """,
                (
                    rid,
                    start_attempt,
                ),
            )

            new_statuses = [
                row[0]
                for row in cur.fetchall()
            ]

    assert new_statuses == [
        "SUCCESS",
        "FAILED",
    ]

    print()
    print(
        "===== PHASE 11 "
        "RECONCILIATION ACCEPTANCE ====="
    )
    print(f"run_id={rid}")
    print("cases=806,760")
    print("matched=798,760")
    print("exception_cases=8,000")
    print("participants=1,613,520")
    print("exception_rows=8,000")
    print("bridge_rows=14,000")
    print("status_taxonomy=PASS")
    print("same_run_retry=PASS")
    print("forced_rollback=PASS")
    print("hidden_gt_isolation=PASS")
    print("baseline_isolation=PASS")
    print("run_isolation=PASS")
    print("working_feed_immutability=PASS")
    print("pipeline_status_preserved=PASS")
