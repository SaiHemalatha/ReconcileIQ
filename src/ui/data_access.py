"""
Phase 16 read-only data service for the ReconcileIQ Streamlit app.

The UI reads only trusted persisted reporting and operational outputs.
No business logic, anomaly ground truth, Silver baselines, or working
feeds are consumed here.
"""

from contextlib import contextmanager

import pandas as pd
import psycopg2
from psycopg2 import sql


DEFAULT_DB = "dbname=reconcileiq user=hema"
DEFAULT_ROLE = "reconcileiq_streamlit"


@contextmanager
def readonly_connection(
    db_connection_string=DEFAULT_DB,
    execution_role=DEFAULT_ROLE,
):
    conn = psycopg2.connect(db_connection_string)

    try:
        conn.set_session(readonly=True, autocommit=False)

        with conn.cursor() as cur:
            if execution_role:
                cur.execute(
                    sql.SQL("SET ROLE {}").format(
                        sql.Identifier(execution_role)
                    )
                )

            cur.execute("SET LOCAL statement_timeout = '30s'")

        yield conn
        conn.rollback()

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


def _frame(
    query,
    params=(),
    db_connection_string=DEFAULT_DB,
    execution_role=DEFAULT_ROLE,
):
    with readonly_connection(
        db_connection_string,
        execution_role,
    ) as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            rows = cur.fetchall()
            columns = [desc.name for desc in cur.description]

    return pd.DataFrame(rows, columns=columns)


def list_runs(
    db_connection_string=DEFAULT_DB,
    execution_role=DEFAULT_ROLE,
):
    return _frame(
        """
        SELECT
            f.run_id,
            d.full_date AS business_date,
            f.success_flag,
            f.eligible_count,
            f.evaluated_count,
            f.deferred_within_sla_count
        FROM gold.fact_pipeline_run f
        JOIN gold.dim_date d
          ON d.date_key = f.run_date_key
        ORDER BY f.run_id DESC
        """,
        db_connection_string=db_connection_string,
        execution_role=execution_role,
    )


def overview_metrics(
    run_id,
    db_connection_string=DEFAULT_DB,
    execution_role=DEFAULT_ROLE,
):
    return _frame(
        """
        SELECT
            %s::bigint AS run_id,

            (
                SELECT count(*)
                FROM gold.fact_transaction
                WHERE run_id = %s
            ) AS transaction_rows,

            (
                SELECT count(*)
                FROM gold.fact_settlement
                WHERE run_id = %s
            ) AS settlement_rows,

            (
                SELECT count(*)
                FROM gold.fact_reconciliation_case
                WHERE run_id = %s
            ) AS reconciliation_cases,

            (
                SELECT count(*)
                FROM gold.fact_reconciliation_case
                WHERE run_id = %s
                  AND is_matched
            ) AS matched_cases,

            (
                SELECT count(*)
                FROM gold.fact_reconciliation_case
                WHERE run_id = %s
                  AND NOT is_matched
            ) AS exception_cases,

            (
                SELECT coalesce(sum(value_at_risk), 0)
                FROM gold.fact_reconciliation_case
                WHERE run_id = %s
                  AND NOT is_matched
            ) AS value_at_risk,

            (
                SELECT coalesce(sum(records_failed), 0)
                FROM gold.fact_dq_result
                WHERE run_id = %s
            ) AS dq_failed_records,

            (
                SELECT count(*)
                FROM gold.fact_early_warning
                WHERE run_id = %s
                  AND monitoring_status = 'FLAGGED'
            ) AS flagged_early_warnings
        """,
        (run_id,) * 9,
        db_connection_string,
        execution_role,
    )


def reconciliation_statuses(
    run_id,
    db_connection_string=DEFAULT_DB,
    execution_role=DEFAULT_ROLE,
):
    return _frame(
        """
        SELECT
            s.status,
            s.is_exception,
            count(*) AS case_count,
            coalesce(sum(f.value_at_risk), 0) AS value_at_risk
        FROM gold.fact_reconciliation_case f
        JOIN gold.dim_reconciliation_status s
          ON s.reconciliation_status_key =
             f.reconciliation_status_key
        WHERE f.run_id = %s
        GROUP BY s.status, s.is_exception
        ORDER BY case_count DESC, s.status
        """,
        (run_id,),
        db_connection_string,
        execution_role,
    )


def reconciliation_exceptions(
    run_id,
    limit=500,
    db_connection_string=DEFAULT_DB,
    execution_role=DEFAULT_ROLE,
):
    limit = max(1, min(int(limit), 5000))

    return _frame(
        """
        SELECT
            rr.reconciliation_id,
            rr.primary_status,
            rr.transaction_id,
            rr.settlement_id,
            rr.value_at_risk,
            rr.evaluated_at,
            re.exception_type,
            re.severity_snapshot AS severity,
            re.detail,
            re.detected_at
        FROM recon.reconciliation_result rr
        JOIN recon.reconciliation_exception re
          ON re.reconciliation_id = rr.reconciliation_id
         AND re.run_id = rr.run_id
        WHERE rr.run_id = %s
        ORDER BY
            rr.value_at_risk DESC NULLS LAST,
            rr.reconciliation_id
        LIMIT %s
        """,
        (run_id, limit),
        db_connection_string,
        execution_role,
    )


def dq_results(
    run_id,
    db_connection_string=DEFAULT_DB,
    execution_role=DEFAULT_ROLE,
):
    return _frame(
        """
        SELECT
            r.rule_key,
            r.rule_name,
            r.dimension,
            r.target_dataset,
            f.records_evaluated,
            f.records_failed,
            f.failure_rate,
            f.pass_fail,
            s.severity
        FROM gold.fact_dq_result f
        JOIN gold.dim_dq_rule r
          ON r.dq_rule_key = f.dq_rule_key
        LEFT JOIN gold.dim_severity s
          ON s.severity_key = f.severity_key
        WHERE f.run_id = %s
        ORDER BY
            f.records_failed DESC,
            r.rule_key
        """,
        (run_id,),
        db_connection_string,
        execution_role,
    )


def early_warning_results(
    run_id,
    db_connection_string=DEFAULT_DB,
    execution_role=DEFAULT_ROLE,
):
    return _frame(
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
        db_connection_string,
        execution_role,
    )


def evidence_summary(
    run_id,
    db_connection_string=DEFAULT_DB,
    execution_role=DEFAULT_ROLE,
):
    return _frame(
        """
        SELECT
            CASE
                WHEN scope_description LIKE 'run_summary:%%'
                    THEN 'Run summary'
                WHEN scope_description LIKE 'dq_rule:%%'
                    THEN 'DQ rule'
                WHEN scope_description LIKE
                     'reconciliation_exception_case:%%'
                    THEN 'Reconciliation exception'
                ELSE 'Other'
            END AS evidence_scope,
            count(*) AS bundle_count
        FROM ai.evidence_bundle
        WHERE run_id = %s
        GROUP BY 1
        ORDER BY 1
        """,
        (run_id,),
        db_connection_string,
        execution_role,
    )


def evidence_bundle_choices(
    run_id,
    scope_type,
    limit=1000,
    db_connection_string=DEFAULT_DB,
    execution_role=DEFAULT_ROLE,
):
    scope_type = str(scope_type)
    limit = max(1, min(int(limit), 5000))

    return _frame(
        """
        SELECT
            evidence_bundle_id,
            scope_description,
            bundle_hash,
            payload #>> '{scope,type}' AS scope_type
        FROM ai.evidence_bundle
        WHERE run_id = %s
          AND payload #>> '{scope,type}' = %s
        ORDER BY evidence_bundle_id
        LIMIT %s
        """,
        (run_id, scope_type, limit),
        db_connection_string,
        execution_role,
    )


def reconciliation_case_detail(
    reconciliation_id,
    db_connection_string=DEFAULT_DB,
    execution_role=DEFAULT_ROLE,
):
    case = _frame(
        """
        SELECT
            rr.reconciliation_id,
            rr.run_id,
            rr.primary_status,
            rr.transaction_id,
            rr.settlement_id,
            rr.value_at_risk,
            rr.evaluated_at
        FROM recon.reconciliation_result rr
        WHERE rr.reconciliation_id = %s
        """,
        (int(reconciliation_id),),
        db_connection_string,
        execution_role,
    )

    exceptions = _frame(
        """
        SELECT
            re.recon_exception_id,
            re.exception_type,
            re.severity_snapshot AS severity,
            re.detail,
            re.detected_at
        FROM recon.reconciliation_exception re
        WHERE re.reconciliation_id = %s
        ORDER BY re.recon_exception_id
        """,
        (int(reconciliation_id),),
        db_connection_string,
        execution_role,
    )

    participants = _frame(
        """
        SELECT
            rp.participant_id,
            rp.feed_type,
            rp.working_row_id,
            rp.business_id
        FROM recon.reconciliation_participant rp
        WHERE rp.reconciliation_id = %s
        ORDER BY rp.participant_id
        """,
        (int(reconciliation_id),),
        db_connection_string,
        execution_role,
    )

    return {
        "case": case,
        "exceptions": exceptions,
        "participants": participants,
    }


def evidence_bundle_detail(
    evidence_bundle_id,
    db_connection_string=DEFAULT_DB,
    execution_role=DEFAULT_ROLE,
):
    return _frame(
        """
        SELECT
            evidence_bundle_id,
            run_id,
            business_date,
            scope_description,
            bundle_hash,
            payload
        FROM ai.evidence_bundle
        WHERE evidence_bundle_id = %s
        """,
        (int(evidence_bundle_id),),
        db_connection_string,
        execution_role,
    )
