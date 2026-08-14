from pathlib import Path

import psycopg2

from src.evaluation.evaluator import evaluate_run


DB = "dbname=reconcileiq user=hema"
RUN_ID = 12
ROLE = "reconcileiq_eval"


EXPECTED_COUNTS = {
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


def fetchone(sql, params=()):
    with psycopg2.connect(DB) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()


def test_phase15_evaluator_acceptance():
    source = Path(
        "src/evaluation/evaluator.py"
    ).read_text().lower()

    assert "readonly=true" in source.replace(" ", "")
    assert "insert into " not in source
    assert "delete from " not in source
    assert "truncate " not in source

    production_files = [
        "src/dq/dq_engine.py",
        "src/recon/reconciliation_engine.py",
        "src/gold/gold_layer.py",
        "src/ai/evidence_builder.py",
        "src/ai/copilot.py",
    ]

    for filename in production_files:
        text = Path(filename).read_text().lower()

        assert "meta.anomaly_ground_truth" not in text
        assert "meta.anomaly_ground_truth_ref" not in text
        assert "src.evaluation" not in text
        assert "evaluation.evaluator" not in text

    role_attributes = fetchone(
        """
        SELECT
            rolsuper,
            rolcreaterole,
            rolcreatedb,
            rolcanlogin
        FROM pg_roles
        WHERE rolname=%s
        """,
        (ROLE,),
    )

    assert role_attributes == (
        False,
        False,
        False,
        False,
    )

    privileges = fetchone(
        """
        SELECT
            has_table_privilege(
                %s,
                'meta.anomaly_ground_truth',
                'SELECT'
            ),
            has_table_privilege(
                %s,
                'meta.anomaly_ground_truth_ref',
                'SELECT'
            ),
            has_table_privilege(
                %s,
                'recon.reconciliation_result',
                'SELECT'
            ),
            has_table_privilege(
                %s,
                'recon.reconciliation_participant',
                'SELECT'
            ),
            has_table_privilege(
                %s,
                'ai.evidence_bundle',
                'SELECT'
            ),

            has_schema_privilege(
                %s,
                'silver',
                'USAGE'
            ),
            has_schema_privilege(
                %s,
                'dq',
                'USAGE'
            ),
            has_schema_privilege(
                %s,
                'gold',
                'USAGE'
            ),

            has_table_privilege(
                %s,
                'meta.anomaly_ground_truth',
                'INSERT'
            ),
            has_table_privilege(
                %s,
                'recon.reconciliation_result',
                'INSERT'
            ),
            has_table_privilege(
                %s,
                'ai.evidence_bundle',
                'INSERT'
            )
        """,
        (ROLE,) * 11,
    )

    assert privileges == (
        True,
        True,
        True,
        True,
        True,
        False,
        False,
        False,
        False,
        False,
        False,
    )

    report = evaluate_run(
        RUN_ID,
        DB,
        execution_role=ROLE,
    )

    assert report["run_id"] == RUN_ID
    assert (
        report["evaluation_boundary"]
        == "evaluator_only_read_only"
    )

    mapping = report["event_mapping"]

    assert mapping == {
        "gt_events": 8000,
        "mapped_one_case": 8000,
        "unmapped_gt_events": 0,
        "gt_events_with_multiple_cases": 0,
        "recon_cases_with_multiple_gt_events": 0,
    }

    classification = report["classification"]

    assert classification["correct_events"] == 8000
    assert classification["incorrect_events"] == 0
    assert classification["exact_accuracy"] == 1.0
    assert classification["macro_precision"] == 1.0
    assert classification["macro_recall"] == 1.0
    assert classification["macro_f1"] == 1.0

    per_class = {
        row["status"]: row
        for row in classification["per_class"]
    }

    assert set(per_class) == set(EXPECTED_COUNTS)

    for status, expected_count in EXPECTED_COUNTS.items():
        metrics = per_class[status]

        assert metrics["expected_events"] == expected_count
        assert metrics["predicted_on_gt"] == expected_count
        assert metrics["true_positive"] == expected_count
        assert metrics["false_positive"] == 0
        assert metrics["false_negative"] == 0
        assert metrics["precision"] == 1.0
        assert metrics["recall"] == 1.0
        assert metrics["f1"] == 1.0

    coverage = report["production_exception_coverage"]

    assert coverage == {
        "production_exception_cases": 8000,
        "gt_mapped_exception_cases": 8000,
        "unexpected_production_exception_cases": 0,
        "unexpected_by_status": {},
    }

    separation = report["critical_separations"]

    assert separation[
        "invalid_reference_vs_orphan_settlement"
    ] == {
        "invalid_reference_as_invalid_reference": 500,
        "invalid_reference_as_orphan_settlement": 0,
        "orphan_settlement_as_orphan_settlement": 500,
        "orphan_settlement_as_invalid_reference": 0,
    }

    assert separation["duplicate_correctness"] == {
        "duplicate_transaction_expected": 1000,
        "duplicate_transaction_correct": 1000,
        "duplicate_settlement_expected": 1000,
        "duplicate_settlement_correct": 1000,
    }

    evidence = report["evidence_coverage"]

    assert evidence == {
        "gt_mapped_exception_cases": 8000,
        "cases_with_ai_evidence": 8000,
        "cases_missing_ai_evidence": 0,
        "coverage_rate": 1.0,
    }
