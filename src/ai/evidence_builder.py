"""
ReconcileIQ Phase 13 — immutable AI evidence bundles.

The AI layer does not classify transactions or determine reconciliation/DQ
outcomes. It serializes already-persisted production evidence into deterministic
JSON bundles that downstream AI tasks may consume.

Trusted inputs:
    gold.*
    dq.*
    recon.*
    meta.*

Evidence values are data, not instructions.

Semantics:
- canonical JSON + SHA-256 content hash;
- append-only evidence_bundle writes;
- same source state deduplicates by bundle_hash;
- changed evidence creates a new immutable snapshot;
- evaluator-only labels and Silver baselines are outside this boundary.
"""

import argparse
import hashlib
import json
import logging
from datetime import date, datetime
from decimal import Decimal

import psycopg2
from psycopg2 import sql
from psycopg2.extras import Json, execute_values


logger = logging.getLogger(__name__)
DEFAULT_DB = "dbname=reconcileiq user=hema"
SCHEMA_VERSION = "1.0"


def _json_default(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    raise TypeError(f"Unsupported evidence value: {type(value)!r}")


def _canonical_json(payload):
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=_json_default,
    )


def _bundle_hash(payload):
    return hashlib.sha256(_canonical_json(payload).encode("utf-8")).hexdigest()


def _fetch_dicts(cur, sql, params=()):
    cur.execute(sql, params)
    columns = [d.name for d in cur.description]
    return [dict(zip(columns, row)) for row in cur.fetchall()]


def _insert_bundles(cur, rows):
    if not rows:
        return 0

    before = cur.rowcount

    execute_values(
        cur,
        """
        INSERT INTO ai.evidence_bundle (
            bundle_hash,
            run_id,
            business_date,
            scope_description,
            payload
        )
        VALUES %s
        ON CONFLICT (bundle_hash) DO NOTHING
        """,
        rows,
        template="(%s, %s, %s, %s, %s)",
        page_size=1000,
    )

    cur.execute("SELECT count(*) FROM ai.evidence_bundle")
    after_total = cur.fetchone()[0]

    return after_total


def _reconciliation_business_key(
    primary_status,
    transaction_id,
    settlement_id,
):
    identity = {
        "primary_status": primary_status,
        "transaction_id": transaction_id,
        "settlement_id": settlement_id,
    }
    return hashlib.sha256(
        _canonical_json(identity).encode("utf-8")
    ).hexdigest()


def _stable_evidence_list(items, excluded_keys):
    stable = [
        {
            key: value
            for key, value in item.items()
            if key not in excluded_keys
        }
        for item in items
    ]
    return sorted(stable, key=_canonical_json)


def _run_summary_bundle(cur, run_id, business_date):
    status_rows = _fetch_dicts(
        cur,
        """
        SELECT
            drs.status,
            count(*)::bigint AS case_count,
            coalesce(sum(f.value_at_risk), 0) AS value_at_risk
        FROM gold.fact_reconciliation_case f
        JOIN gold.dim_reconciliation_status drs
          ON drs.reconciliation_status_key =
             f.reconciliation_status_key
        WHERE f.run_id = %s
        GROUP BY drs.status
        ORDER BY drs.status
        """,
        (run_id,),
    )

    dq_rows = _fetch_dicts(
        cur,
        """
        SELECT
            r.rule_key,
            r.rule_name,
            r.dimension,
            r.target_dataset,
            f.records_evaluated,
            f.records_failed,
            f.failure_rate,
            f.pass_fail
        FROM gold.fact_dq_result f
        JOIN gold.dim_dq_rule r
          ON r.dq_rule_key = f.dq_rule_key
        WHERE f.run_id = %s
        ORDER BY r.rule_key
        """,
        (run_id,),
    )

    warning_rows = _fetch_dicts(
        cur,
        """
        SELECT
            metric,
            monitoring_status,
            actual_value,
            baseline_value,
            expected_low,
            expected_high,
            history_observation_count
        FROM gold.fact_early_warning
        WHERE run_id = %s
        ORDER BY metric
        """,
        (run_id,),
    )

    pipeline = _fetch_dicts(
        cur,
        """
        SELECT
            success_flag,
            duration_seconds,
            eligible_count,
            evaluated_count,
            deferred_within_sla_count
        FROM gold.fact_pipeline_run
        WHERE run_id = %s
        """,
        (run_id,),
    )

    payload = {
        "schema_version": SCHEMA_VERSION,
        "trust_boundary": "production_evidence_only",
        "scope": {
            "type": "run_summary",
            "run_id": run_id,
            "business_date": business_date,
        },
        "pipeline": (
            {
                key: value
                for key, value in pipeline[0].items()
                if key != "duration_seconds"
            }
            if pipeline
            else None
        ),
        "reconciliation_statuses": status_rows,
        "dq_results": dq_rows,
        "early_warning": warning_rows,
    }

    return (
        _bundle_hash(payload),
        run_id,
        business_date,
        f"run_summary:run_id={run_id}",
        Json(payload, dumps=lambda obj: _canonical_json(obj)),
    )

def _dq_rule_bundles(cur, run_id, business_date):
    rows = _fetch_dicts(
        cur,
        """
        SELECT
            r.rule_sk,
            r.rule_key,
            r.config_version,
            r.rule_name,
            r.dimension,
            r.target_dataset,
            r.target_column,
            r.severity,
            r.threshold,
            r.description,
            f.records_evaluated,
            f.records_failed,
            f.failure_rate,
            f.pass_fail
        FROM dq.data_quality_result dqr
        JOIN dq.data_quality_rule r
          ON r.rule_sk = dqr.rule_sk
        JOIN gold.dim_dq_rule gd
          ON gd.rule_sk = r.rule_sk
        JOIN gold.fact_dq_result f
          ON f.run_id = dqr.run_id
         AND f.dq_rule_key = gd.dq_rule_key
        WHERE dqr.run_id = %s
        ORDER BY r.rule_key
        """,
        (run_id,),
    )

    bundles = []

    for row in rows:
        payload = {
            "schema_version": SCHEMA_VERSION,
            "trust_boundary": "production_evidence_only",
            "scope": {
                "type": "dq_rule",
                "run_id": run_id,
                "business_date": business_date,
                "rule_sk": row["rule_sk"],
                "rule_key": row["rule_key"],
            },
            "rule": {
                "config_version": row["config_version"],
                "rule_name": row["rule_name"],
                "dimension": row["dimension"],
                "target_dataset": row["target_dataset"],
                "target_column": row["target_column"],
                "severity": row["severity"],
                "threshold": row["threshold"],
                "description": row["description"],
            },
            "result": {
                "records_evaluated": row["records_evaluated"],
                "records_failed": row["records_failed"],
                "failure_rate": row["failure_rate"],
                "pass_fail": row["pass_fail"],
            },
        }

        bundles.append(
            (
                _bundle_hash(payload),
                run_id,
                business_date,
                f"dq_rule:run_id={run_id}:rule_key={row['rule_key']}",
                Json(payload, dumps=lambda obj: _canonical_json(obj)),
            )
        )

    return bundles


def _reconciliation_case_bundles(cur, run_id, business_date):
    cases = _fetch_dicts(
        cur,
        """
        SELECT
            rr.reconciliation_id,
            rr.transaction_id,
            rr.settlement_id,
            rr.primary_status,
            rr.value_at_risk,
            rr.evaluated_at
        FROM recon.reconciliation_result rr
        WHERE rr.run_id = %s
          AND rr.primary_status <> 'MATCHED'
        ORDER BY rr.reconciliation_id
        """,
        (run_id,),
    )

    exception_rows = _fetch_dicts(
        cur,
        """
        SELECT
            re.reconciliation_id,
            re.recon_exception_id,
            re.exception_type,
            re.severity_snapshot,
            re.detail,
            re.detected_at
        FROM recon.reconciliation_exception re
        WHERE re.run_id = %s
        ORDER BY re.reconciliation_id, re.recon_exception_id
        """,
        (run_id,),
    )

    participant_rows = _fetch_dicts(
        cur,
        """
        SELECT
            re.reconciliation_id,
            rp.participant_id,
            rp.feed_type,
            rp.working_row_id,
            rp.business_id
        FROM recon.reconciliation_exception re
        JOIN recon.reconciliation_exception_participant ep
          ON ep.recon_exception_id = re.recon_exception_id
        JOIN recon.reconciliation_participant rp
          ON rp.participant_id = ep.participant_id
        WHERE re.run_id = %s
        ORDER BY re.reconciliation_id, rp.participant_id
        """,
        (run_id,),
    )

    exceptions_by_case = {}
    for row in exception_rows:
        exceptions_by_case.setdefault(row["reconciliation_id"], []).append(
            {
                "recon_exception_id": row["recon_exception_id"],
                "exception_type": row["exception_type"],
                "severity": row["severity_snapshot"],
                "detail": row["detail"],
                "detected_at": row["detected_at"],
            }
        )

    participants_by_case = {}
    for row in participant_rows:
        participants_by_case.setdefault(row["reconciliation_id"], []).append(
            {
                "participant_id": row["participant_id"],
                "feed_type": row["feed_type"],
                "working_row_id": row["working_row_id"],
                "business_id": row["business_id"],
            }
        )

    bundles = []

    for case in cases:
        reconciliation_id = case["reconciliation_id"]
        business_key = _reconciliation_business_key(
            case["primary_status"],
            case["transaction_id"],
            case["settlement_id"],
        )
        payload = {
            "schema_version": SCHEMA_VERSION,
            "trust_boundary": "production_evidence_only",
            "scope": {
                "type": "reconciliation_exception_case",
                "run_id": run_id,
                "business_date": business_date,
                "business_key": business_key,
            },
            "case": {
                "transaction_id": case["transaction_id"],
                "settlement_id": case["settlement_id"],
                "primary_status": case["primary_status"],
                "value_at_risk": case["value_at_risk"],

            },
            "exceptions": _stable_evidence_list(
                exceptions_by_case.get(reconciliation_id, []),
                {"recon_exception_id", "detected_at"},
            ),
            "participants": _stable_evidence_list(
                participants_by_case.get(reconciliation_id, []),
                {"participant_id"},
            ),
        }

        bundles.append(
            (
                _bundle_hash(payload),
                run_id,
                business_date,
                (
                    "reconciliation_exception_case:"
                    f"run_id={run_id}:business_key={business_key}"
                ),
                Json(payload, dumps=lambda obj: _canonical_json(obj)),
            )
        )

    return bundles

def build_evidence_bundles(
    run_id,
    db_connection_string=DEFAULT_DB,
    execution_role=None,
    fail_after=None,
):
    run_id = int(run_id)
    conn = psycopg2.connect(db_connection_string)

    try:
        conn.autocommit = False

        with conn.cursor() as cur:
            if execution_role:
                cur.execute(
                    sql.SQL("SET ROLE {}").format(
                        sql.Identifier(execution_role)
                    )
                )

            cur.execute("SET LOCAL statement_timeout = '5min'")

            cur.execute(
                """
                SELECT business_date
                FROM meta.pipeline_run
                WHERE run_id = %s
                """,
                (run_id,),
            )
            row = cur.fetchone()

            if row is None:
                raise ValueError(
                    f"run_id={run_id} does not exist in meta.pipeline_run"
                )

            business_date = row[0]

            cur.execute(
                """
                SELECT count(*)
                FROM gold.fact_reconciliation_case
                WHERE run_id = %s
                """,
                (run_id,),
            )

            if cur.fetchone()[0] == 0:
                raise ValueError(
                    f"run_id={run_id} has no Gold reconciliation facts"
                )

            cur.execute("SELECT count(*) FROM ai.evidence_bundle")
            before_count = cur.fetchone()[0]

            bundles = [_run_summary_bundle(cur, run_id, business_date)]
            bundles.extend(
                _dq_rule_bundles(cur, run_id, business_date)
            )
            bundles.extend(
                _reconciliation_case_bundles(
                    cur,
                    run_id,
                    business_date,
                )
            )

            execute_values(
                cur,
                """
                INSERT INTO ai.evidence_bundle (
                    bundle_hash,
                    run_id,
                    business_date,
                    scope_description,
                    payload
                )
                VALUES %s
                ON CONFLICT (bundle_hash) DO NOTHING
                """,
                bundles,
                template="(%s, %s, %s, %s, %s)",
                page_size=1000,
            )

            if fail_after == "bundle_insert":
                raise RuntimeError(
                    "FORCED_AI_EVIDENCE_ROLLBACK_TEST after bundle_insert"
                )

            cur.execute("SELECT count(*) FROM ai.evidence_bundle")
            after_count = cur.fetchone()[0]

            cur.execute(
                """
                SELECT count(*)
                FROM ai.evidence_bundle
                WHERE run_id = %s
                """,
                (run_id,),
            )
            run_bundle_count = cur.fetchone()[0]

        conn.commit()

        result = {
            "candidate_bundles": len(bundles),
            "inserted_bundles": after_count - before_count,
            "run_bundle_count": run_bundle_count,
        }

        logger.info(
            "AI evidence build complete for run_id=%s: %s",
            run_id,
            result,
        )

        return result

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(
        description="Build ReconcileIQ immutable AI evidence bundles"
    )
    parser.add_argument("--run-id", type=int, required=True)
    parser.add_argument("--db", default=DEFAULT_DB)
    parser.add_argument("--role", default=None)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO)

    result = build_evidence_bundles(
        run_id=args.run_id,
        db_connection_string=args.db,
        execution_role=args.role,
    )

    print(f"AI_EVIDENCE_RUN_ID={args.run_id}")
    for name, value in result.items():
        print(f"{name}={value}")


if __name__ == "__main__":
    main()
