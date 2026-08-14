"""
ReconcileIQ Phase 10 — Data Quality acceptance test.

Requires an already-materialized Scenario A run:

    RECONCILEIQ_DQ_RUN_ID=<run_id> \
    python -m pytest tests/test_dq_acceptance.py -v -s

This is a focused integration acceptance test, not a micro-unit suite.
"""

from __future__ import annotations

import os
from pathlib import Path

import psycopg2
import pytest

from src.pipeline.run_dq_stage import run_dq_pipeline_stage


DB_DSN = os.getenv(
    "RECONCILEIQ_DB_DSN",
    "dbname=reconcileiq user=hema",
)

EXPECTED_TXNS = 1_030_493
EXPECTED_STLS = 806_760

EXPECTED_FAILURES = {
    "txn_id_unique": 2_000,
    "settlement_id_unique": 2_000,
    "settlement_txn_ref_format": 500,
    "settlement_txn_ref_exists": 500,
}


def get_run_id() -> int:
    raw = os.getenv("RECONCILEIQ_DQ_RUN_ID")
    if not raw:
        pytest.fail("RECONCILEIQ_DQ_RUN_ID is required")
    return int(raw)


def connect():
    return psycopg2.connect(DB_DSN)


def working_counts(run_id: int) -> tuple[int, int]:
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    (SELECT COUNT(*)
                     FROM silver.transaction_working
                     WHERE run_id = %s),
                    (SELECT COUNT(*)
                     FROM silver.settlement_working
                     WHERE run_id = %s)
                """,
                (run_id, run_id),
            )
            txns, stls = cur.fetchone()
            return int(txns), int(stls)


def pipeline_status(run_id: int) -> str:
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status FROM meta.pipeline_run WHERE run_id = %s",
                (run_id,),
            )
            row = cur.fetchone()
            assert row is not None
            return row[0]


def max_dq_attempt(run_id: int) -> int:
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COALESCE(MAX(attempt_number), 0)
                FROM meta.pipeline_stage_run
                WHERE run_id = %s
                  AND stage_name = 'dq'
                """,
                (run_id,),
            )
            return int(cur.fetchone()[0])


def logical_signature(run_id: int) -> tuple:
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT md5(string_agg(
                    r.rule_key || '|' ||
                    dr.records_evaluated::text || '|' ||
                    dr.records_failed::text || '|' ||
                    dr.failure_rate::text || '|' ||
                    dr.pass_fail::text,
                    E'\n'
                    ORDER BY r.rule_key
                ))
                FROM dq.data_quality_result dr
                JOIN dq.data_quality_rule r
                  ON r.rule_sk = dr.rule_sk
                WHERE dr.run_id = %s
                """,
                (run_id,),
            )
            rule_hash = cur.fetchone()[0]

            cur.execute(
                """
                SELECT md5(string_agg(
                    r.rule_key || '|' ||
                    COALESCE(de.working_row_id::text, '') || '|' ||
                    COALESCE(de.business_id, '') || '|' ||
                    de.severity_snapshot || '|' ||
                    COALESCE(de.detected_value, ''),
                    E'\n'
                    ORDER BY
                        r.rule_key,
                        de.working_row_id,
                        de.business_id,
                        de.detected_value
                ))
                FROM dq.data_quality_exception de
                JOIN dq.data_quality_result dr
                  ON dr.result_id = de.result_id
                JOIN dq.data_quality_rule r
                  ON r.rule_sk = dr.rule_sk
                WHERE de.run_id = %s
                """,
                (run_id,),
            )
            exception_hash = cur.fetchone()[0]

            cur.execute(
                """
                SELECT md5(string_agg(
                    metric || '|' ||
                    COALESCE(actual_value::text, '') || '|' ||
                    COALESCE(baseline_value::text, '') || '|' ||
                    COALESCE(expected_low::text, '') || '|' ||
                    COALESCE(expected_high::text, '') || '|' ||
                    COALESCE(history_observation_count::text, '') || '|' ||
                    monitoring_status || '|' ||
                    COALESCE(severity, ''),
                    E'\n'
                    ORDER BY metric
                ))
                FROM dq.early_warning_result
                WHERE run_id = %s
                """,
                (run_id,),
            )
            ew_hash = cur.fetchone()[0]

    return rule_hash, exception_hash, ew_hash


def assert_security_boundary() -> None:
    conn = connect()

    try:
        with conn.cursor() as cur:
            cur.execute("BEGIN")
            cur.execute("SET ROLE reconcileiq_dq")

            cur.execute("SELECT current_role")
            assert cur.fetchone()[0] == "reconcileiq_dq"

            cur.execute(
                """
                SELECT
                    has_table_privilege(
                        current_role,
                        'meta.anomaly_ground_truth',
                        'SELECT'
                    ),
                    has_table_privilege(
                        current_role,
                        'meta.anomaly_ground_truth_ref',
                        'SELECT'
                    )
                """
            )

            can_read_gt, can_read_gt_refs = cur.fetchone()

            assert can_read_gt is False
            assert can_read_gt_refs is False

            cur.execute("ROLLBACK")

    finally:
        conn.close()


def assert_material_output(run_id: int) -> None:
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM dq.data_quality_result
                WHERE run_id = %s
                """,
                (run_id,),
            )
            assert cur.fetchone()[0] == 12

            cur.execute(
                """
                SELECT COUNT(*)
                FROM dq.data_quality_exception
                WHERE run_id = %s
                """,
                (run_id,),
            )
            assert cur.fetchone()[0] == 5_000

            cur.execute(
                """
                SELECT COUNT(*)
                FROM dq.early_warning_result
                WHERE run_id = %s
                """,
                (run_id,),
            )
            assert cur.fetchone()[0] == 3

            cur.execute(
                """
                SELECT r.rule_key, dr.records_failed
                FROM dq.data_quality_result dr
                JOIN dq.data_quality_rule r
                  ON r.rule_sk = dr.rule_sk
                WHERE dr.run_id = %s
                """,
                (run_id,),
            )

            failures = dict(cur.fetchall())

            for rule_key, expected in EXPECTED_FAILURES.items():
                assert failures[rule_key] == expected

            for rule_key, observed in failures.items():
                if rule_key not in EXPECTED_FAILURES:
                    assert observed == 0, (
                        f"Unexpected failure count: "
                        f"{rule_key}={observed}"
                    )

            cur.execute(
                """
                SELECT
                    COUNT(*) FILTER (
                        WHERE rf.exception_id IS NOT NULL
                    ),
                    COUNT(*) FILTER (
                        WHERE re.exception_id IS NOT NULL
                    ),
                    COUNT(*) FILTER (
                        WHERE rf.exception_id IS NOT NULL
                          AND re.exception_id IS NOT NULL
                    )
                FROM silver.settlement_working s

                LEFT JOIN (
                    SELECT de.working_row_id, de.exception_id
                    FROM dq.data_quality_exception de
                    JOIN dq.data_quality_result dr
                      ON dr.result_id = de.result_id
                    JOIN dq.data_quality_rule r
                      ON r.rule_sk = dr.rule_sk
                    WHERE de.run_id = %s
                      AND r.rule_key =
                          'settlement_txn_ref_format'
                ) rf
                  ON rf.working_row_id = s.stl_row_id

                LEFT JOIN (
                    SELECT de.working_row_id, de.exception_id
                    FROM dq.data_quality_exception de
                    JOIN dq.data_quality_result dr
                      ON dr.result_id = de.result_id
                    JOIN dq.data_quality_rule r
                      ON r.rule_sk = dr.rule_sk
                    WHERE de.run_id = %s
                      AND r.rule_key =
                          'settlement_txn_ref_exists'
                ) re
                  ON re.working_row_id = s.stl_row_id

                WHERE s.run_id = %s
                """,
                (run_id, run_id, run_id),
            )

            malformed, unresolved, overlap = cur.fetchone()

            assert malformed == 500
            assert unresolved == 500
            assert overlap == 0

            cur.execute(
                """
                SELECT
                    metric,
                    monitoring_status,
                    history_observation_count
                FROM dq.early_warning_result
                WHERE run_id = %s
                ORDER BY metric
                """,
                (run_id,),
            )

            ew_rows = cur.fetchall()

            assert len(ew_rows) == 3

            for metric, status, history_count in ew_rows:
                assert metric in {
                    "transaction_volume",
                    "settlement_volume",
                    "dq_failure_rate",
                }
                assert status == "INSUFFICIENT_HISTORY"
                assert history_count == 0

            cur.execute(
                """
                SELECT actual_value
                FROM dq.early_warning_result
                WHERE run_id = %s
                  AND metric = 'dq_failure_rate'
                """,
                (run_id,),
            )

            rate = cur.fetchone()[0]

            assert 0 <= rate <= 1


def assert_no_cross_run_mismatch() -> None:
    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(*)
                FROM dq.data_quality_exception de
                JOIN dq.data_quality_result dr
                  ON dr.result_id = de.result_id
                WHERE de.run_id <> dr.run_id
                """
            )

            assert cur.fetchone()[0] == 0


def assert_no_production_gt_reference() -> None:
    repo_root = Path(__file__).resolve().parents[1]

    paths = [
        repo_root / "src" / "dq" / "dq_engine.py",
        repo_root / "src" / "pipeline" / "run_dq_stage.py",
    ]

    forbidden = (
        "meta.anomaly_ground_truth",
        "meta.anomaly_ground_truth_ref",
    )

    for path in paths:
        text = path.read_text(encoding="utf-8")
        for token in forbidden:
            assert token not in text, (
                f"Production DQ source references hidden GT: "
                f"{path} -> {token}"
            )


def test_phase10_dq_acceptance():
    run_id = get_run_id()

    before_working = working_counts(run_id)
    before_pipeline_status = pipeline_status(run_id)
    start_attempt = max_dq_attempt(run_id)

    assert before_working == (
        EXPECTED_TXNS,
        EXPECTED_STLS,
    )

    assert_security_boundary()
    assert_no_production_gt_reference()

    run_dq_pipeline_stage(run_id)

    assert_material_output(run_id)
    assert_no_cross_run_mismatch()

    signature_1 = logical_signature(run_id)

    run_dq_pipeline_stage(run_id)

    signature_2 = logical_signature(run_id)

    assert signature_2 == signature_1

    with pytest.raises(RuntimeError):
        run_dq_pipeline_stage(
            run_id,
            fail_after_rule_key="settlement_id_unique",
        )

    signature_after_failure = logical_signature(run_id)

    assert signature_after_failure == signature_1

    run_dq_pipeline_stage(run_id)

    signature_after_recovery = logical_signature(run_id)

    assert signature_after_recovery == signature_1

    assert working_counts(run_id) == before_working
    assert pipeline_status(run_id) == before_pipeline_status

    with connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT status
                FROM meta.pipeline_stage_run
                WHERE run_id = %s
                  AND stage_name = 'dq'
                  AND attempt_number > %s
                ORDER BY attempt_number
                """,
                (run_id, start_attempt),
            )

            new_attempt_statuses = [
                row[0]
                for row in cur.fetchall()
            ]

    assert new_attempt_statuses == [
        "SUCCESS",
        "SUCCESS",
        "FAILED",
        "SUCCESS",
    ]

    print()
    print("===== PHASE 10 DQ ACCEPTANCE =====")
    print(f"run_id={run_id}")
    print("rule_results=12")
    print("exceptions=5,000")
    print("duplicate_transaction_rows=2,000")
    print("duplicate_settlement_rows=2,000")
    print("malformed_reference_rows=500")
    print("unresolved_reference_rows=500")
    print("reference_overlap=0")
    print("same_run_retry=PASS")
    print("forced_rollback=PASS")
    print("recovery_retry=PASS")
    print("hidden_gt_isolation=PASS")
    print("early_warning_three_state=PASS")
    print("run_isolation=PASS")
    print("working_feed_immutability=PASS")
