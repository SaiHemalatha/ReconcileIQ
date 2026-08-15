"""
ReconcileIQ Phase 15 — evaluator-only deterministic benchmark.

This module is intentionally outside all production execution paths.

It is the ONLY application layer allowed to combine:
    hidden anomaly ground truth
with:
    persisted production reconciliation/evidence outputs

The evaluator never writes to production tables. Database sessions are
explicitly READ ONLY.

Evaluation unit:
    one hidden GT anomaly event -> one production reconciliation case

The bridge is deterministic physical lineage:
    meta.anomaly_ground_truth_ref(ref_stage='working').record_ref
      -> recon.reconciliation_participant.working_row_id
      -> recon.reconciliation_result.reconciliation_id
"""

import argparse
import json
from collections import Counter, defaultdict
from decimal import Decimal

import psycopg2
from psycopg2 import sql
from psycopg2.extras import RealDictCursor


DEFAULT_DB = "dbname=reconcileiq user=hema"
DEFAULT_ROLE = "reconcileiq_eval"


def _safe_ratio(numerator, denominator):
    if not denominator:
        return 0.0
    return float(Decimal(numerator) / Decimal(denominator))


def _f1(precision, recall):
    if precision + recall == 0:
        return 0.0
    return 2.0 * precision * recall / (precision + recall)


def _set_role(cur, execution_role):
    if execution_role:
        cur.execute(
            sql.SQL("SET ROLE {}").format(
                sql.Identifier(execution_role)
            )
        )


def _load_event_predictions(cur, run_id):
    cur.execute(
        """
        WITH working_refs AS (
            SELECT
                g.ground_truth_id,
                g.anomaly_type AS expected_status,
                g.business_case_id,
                r.record_ref
            FROM meta.anomaly_ground_truth g
            JOIN meta.anomaly_ground_truth_ref r
              ON r.ground_truth_id = g.ground_truth_id
            WHERE g.run_id = %s
              AND r.ref_stage = 'working'
        ),
        mapped AS (
            SELECT DISTINCT
                wr.ground_truth_id,
                wr.expected_status,
                wr.business_case_id,
                rr.reconciliation_id,
                rr.primary_status AS predicted_status
            FROM working_refs wr
            JOIN recon.reconciliation_participant rp
              ON rp.working_row_id::text = wr.record_ref
            JOIN recon.reconciliation_result rr
              ON rr.reconciliation_id = rp.reconciliation_id
             AND rr.run_id = %s
        ),
        collapsed AS (
            SELECT
                g.ground_truth_id,
                g.anomaly_type AS expected_status,
                g.business_case_id,
                count(DISTINCT m.reconciliation_id) AS recon_case_count,
                min(m.reconciliation_id) AS reconciliation_id,
                CASE
                    WHEN count(DISTINCT m.reconciliation_id) = 0
                        THEN 'NO_CASE'
                    WHEN count(DISTINCT m.reconciliation_id) = 1
                        THEN min(m.predicted_status)
                    ELSE 'MULTIPLE_CASES'
                END AS predicted_status
            FROM meta.anomaly_ground_truth g
            LEFT JOIN mapped m
              ON m.ground_truth_id = g.ground_truth_id
            WHERE g.run_id = %s
            GROUP BY
                g.ground_truth_id,
                g.anomaly_type,
                g.business_case_id
        )
        SELECT
            ground_truth_id,
            expected_status,
            business_case_id,
            recon_case_count,
            reconciliation_id,
            predicted_status
        FROM collapsed
        ORDER BY ground_truth_id
        """,
        (run_id, run_id, run_id),
    )

    return cur.fetchall()


def _load_production_exceptions(cur, run_id):
    cur.execute(
        """
        SELECT
            reconciliation_id,
            primary_status
        FROM recon.reconciliation_result
        WHERE run_id = %s
          AND primary_status <> 'MATCHED'
        ORDER BY reconciliation_id
        """,
        (run_id,),
    )
    return cur.fetchall()


def _load_evidence_case_ids(cur, run_id):
    cur.execute(
        """
        SELECT DISTINCT
            rr.reconciliation_id
        FROM ai.evidence_bundle eb
        JOIN recon.reconciliation_result rr
          ON rr.run_id = eb.run_id
         AND rr.primary_status =
             eb.payload #>> '{case,primary_status}'
         AND rr.transaction_id IS NOT DISTINCT FROM
             (eb.payload #>> '{case,transaction_id}')
         AND rr.settlement_id IS NOT DISTINCT FROM
             (eb.payload #>> '{case,settlement_id}')
        WHERE eb.run_id = %s
          AND eb.payload #>> '{scope,type}'
              = 'reconciliation_exception_case'
        ORDER BY rr.reconciliation_id
        """,
        (run_id,),
    )
    return {
        row["reconciliation_id"]
        for row in cur.fetchall()
    }


def _build_report(run_id, event_rows, production_rows, evidence_case_ids):
    gt_total = len(event_rows)

    mapped_rows = [
        row for row in event_rows
        if row["recon_case_count"] == 1
    ]

    mapped_count = len(mapped_rows)

    multi_case_events = sum(
        1
        for row in event_rows
        if row["recon_case_count"] > 1
    )

    unmapped_events = sum(
        1
        for row in event_rows
        if row["recon_case_count"] == 0
    )

    correct = sum(
        1
        for row in event_rows
        if row["predicted_status"] == row["expected_status"]
    )

    expected_counts = Counter(
        row["expected_status"]
        for row in event_rows
    )

    predicted_counts_on_gt = Counter(
        row["predicted_status"]
        for row in event_rows
    )

    confusion = Counter(
        (
            row["expected_status"],
            row["predicted_status"],
        )
        for row in event_rows
    )

    gt_by_recon = defaultdict(list)

    for row in mapped_rows:
        gt_by_recon[row["reconciliation_id"]].append(
            row["expected_status"]
        )

    production_exception_ids = {
        row["reconciliation_id"]
        for row in production_rows
    }

    unexpected_production = [
        row
        for row in production_rows
        if row["reconciliation_id"] not in gt_by_recon
    ]

    unexpected_by_status = Counter(
        row["primary_status"]
        for row in unexpected_production
    )

    all_classes = sorted(
        set(expected_counts)
        | {
            row["primary_status"]
            for row in production_rows
        }
    )

    per_class = []

    for class_name in all_classes:
        tp = confusion[(class_name, class_name)]

        fn = (
            expected_counts[class_name]
            - tp
        )

        mapped_wrong_fp = sum(
            count
            for (expected, predicted), count
            in confusion.items()
            if predicted == class_name
            and expected != class_name
        )

        fp = (
            mapped_wrong_fp
            + unexpected_by_status[class_name]
        )

        precision = _safe_ratio(tp, tp + fp)
        recall = _safe_ratio(tp, tp + fn)

        per_class.append(
            {
                "status": class_name,
                "expected_events": expected_counts[class_name],
                "predicted_on_gt": predicted_counts_on_gt[class_name],
                "true_positive": tp,
                "false_positive": fp,
                "false_negative": fn,
                "precision": precision,
                "recall": recall,
                "f1": _f1(precision, recall),
            }
        )

    confusion_rows = [
        {
            "expected_status": expected,
            "predicted_status": predicted,
            "count": count,
        }
        for (expected, predicted), count
        in sorted(confusion.items())
    ]

    invalid_vs_orphan = {
        "invalid_reference_as_invalid_reference":
            confusion[("INVALID_REFERENCE", "INVALID_REFERENCE")],
        "invalid_reference_as_orphan_settlement":
            confusion[("INVALID_REFERENCE", "ORPHAN_SETTLEMENT")],
        "orphan_settlement_as_orphan_settlement":
            confusion[("ORPHAN_SETTLEMENT", "ORPHAN_SETTLEMENT")],
        "orphan_settlement_as_invalid_reference":
            confusion[("ORPHAN_SETTLEMENT", "INVALID_REFERENCE")],
    }

    duplicate_correctness = {
        "duplicate_transaction_expected":
            expected_counts["DUPLICATE_TRANSACTION"],
        "duplicate_transaction_correct":
            confusion[
                (
                    "DUPLICATE_TRANSACTION",
                    "DUPLICATE_TRANSACTION",
                )
            ],
        "duplicate_settlement_expected":
            expected_counts["DUPLICATE_SETTLEMENT"],
        "duplicate_settlement_correct":
            confusion[
                (
                    "DUPLICATE_SETTLEMENT",
                    "DUPLICATE_SETTLEMENT",
                )
            ],
    }

    mapped_case_ids = {
        row["reconciliation_id"]
        for row in mapped_rows
    }

    evidence_covered = (
        mapped_case_ids
        & evidence_case_ids
    )

    evidence_missing = (
        mapped_case_ids
        - evidence_case_ids
    )

    recon_cases_with_multiple_gt = sum(
        1
        for statuses in gt_by_recon.values()
        if len(statuses) > 1
    )

    macro_precision = (
        sum(row["precision"] for row in per_class)
        / len(per_class)
        if per_class
        else 0.0
    )

    macro_recall = (
        sum(row["recall"] for row in per_class)
        / len(per_class)
        if per_class
        else 0.0
    )

    macro_f1 = (
        sum(row["f1"] for row in per_class)
        / len(per_class)
        if per_class
        else 0.0
    )

    return {
        "run_id": run_id,
        "evaluation_boundary": "evaluator_only_read_only",
        "event_mapping": {
            "gt_events": gt_total,
            "mapped_one_case": mapped_count,
            "unmapped_gt_events": unmapped_events,
            "gt_events_with_multiple_cases": multi_case_events,
            "recon_cases_with_multiple_gt_events":
                recon_cases_with_multiple_gt,
        },
        "classification": {
            "correct_events": correct,
            "incorrect_events": gt_total - correct,
            "exact_accuracy": _safe_ratio(correct, gt_total),
            "macro_precision": macro_precision,
            "macro_recall": macro_recall,
            "macro_f1": macro_f1,
            "per_class": per_class,
            "confusion_matrix": confusion_rows,
        },
        "production_exception_coverage": {
            "production_exception_cases":
                len(production_exception_ids),
            "gt_mapped_exception_cases":
                len(mapped_case_ids),
            "unexpected_production_exception_cases":
                len(unexpected_production),
            "unexpected_by_status":
                dict(sorted(unexpected_by_status.items())),
        },
        "critical_separations": {
            "invalid_reference_vs_orphan_settlement":
                invalid_vs_orphan,
            "duplicate_correctness":
                duplicate_correctness,
        },
        "evidence_coverage": {
            "gt_mapped_exception_cases":
                len(mapped_case_ids),
            "cases_with_ai_evidence":
                len(evidence_covered),
            "cases_missing_ai_evidence":
                len(evidence_missing),
            "coverage_rate":
                _safe_ratio(
                    len(evidence_covered),
                    len(mapped_case_ids),
                ),
        },
    }


def evaluate_run(
    run_id,
    db_connection_string=DEFAULT_DB,
    execution_role=DEFAULT_ROLE,
):
    run_id = int(run_id)

    conn = psycopg2.connect(db_connection_string)

    try:
        conn.set_session(
            readonly=True,
            autocommit=False,
        )

        with conn.cursor(
            cursor_factory=RealDictCursor
        ) as cur:
            _set_role(cur, execution_role)

            cur.execute(
                "SET LOCAL statement_timeout = '5min'"
            )

            event_rows = _load_event_predictions(
                cur,
                run_id,
            )

            if not event_rows:
                raise ValueError(
                    f"run_id={run_id} has no evaluator ground truth"
                )

            production_rows = _load_production_exceptions(
                cur,
                run_id,
            )

            evidence_case_ids = _load_evidence_case_ids(
                cur,
                run_id,
            )

            report = _build_report(
                run_id,
                event_rows,
                production_rows,
                evidence_case_ids,
            )

        conn.rollback()
        return report

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(
        description="Evaluate ReconcileIQ deterministic outputs"
    )
    parser.add_argument(
        "--run-id",
        type=int,
        required=True,
    )
    parser.add_argument(
        "--db",
        default=DEFAULT_DB,
    )
    parser.add_argument(
        "--role",
        default=DEFAULT_ROLE,
    )

    args = parser.parse_args()

    report = evaluate_run(
        run_id=args.run_id,
        db_connection_string=args.db,
        execution_role=args.role,
    )

    print(
        json.dumps(
            report,
            indent=2,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
