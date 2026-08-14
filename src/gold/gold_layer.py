"""
ReconcileIQ Phase 12 — Gold Layer.

Materializes conformed BI/reporting dimensions and facts from trusted
production outputs only:

    silver.transaction_working
    silver.settlement_working
    dq.data_quality_rule
    dq.data_quality_result
    dq.early_warning_result
    recon.*
    meta.*

Evaluator-only anomaly labels are intentionally outside this module's
dependency boundary.

Semantics:
- dimensions are conformed shared dimensions;
- facts are run-scoped;
- same-run retry replaces that run atomically;
- any failure rolls the entire Gold build back;
- DQ/reconciliation logic is consumed, never recomputed.
"""

import argparse
import logging

import psycopg2
from psycopg2 import sql

logger = logging.getLogger(__name__)

DEFAULT_DB = "dbname=reconcileiq user=hema"


def _execute(cur, sql, params=()):
    cur.execute(sql, params)


def _count(cur, table, run_id):
    cur.execute(f"SELECT count(*) FROM {table} WHERE run_id = %s", (run_id,))
    return cur.fetchone()[0]


def build_gold(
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
                    sql.SQL("SET ROLE {}").format(sql.Identifier(execution_role))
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
            pipeline_row = cur.fetchone()
            if pipeline_row is None:
                raise ValueError(f"run_id={run_id} does not exist in meta.pipeline_run")

            _execute(
                cur,
                """
                WITH dates(d) AS (
                    SELECT business_date
                    FROM meta.pipeline_run
                    WHERE run_id = %s

                    UNION
                    SELECT transaction_date
                    FROM silver.transaction_working
                    WHERE run_id = %s

                    UNION
                    SELECT settlement_date
                    FROM silver.settlement_working
                    WHERE run_id = %s

                    UNION
                    SELECT evaluated_at::date
                    FROM recon.reconciliation_result
                    WHERE run_id = %s

                    UNION
                    SELECT business_date
                    FROM dq.early_warning_result
                    WHERE run_id = %s
                )
                INSERT INTO gold.dim_date (
                    date_key,
                    full_date,
                    day,
                    month,
                    month_name,
                    quarter,
                    year,
                    day_of_week,
                    day_name,
                    is_weekend
                )
                SELECT
                    to_char(d, 'YYYYMMDD')::integer,
                    d,
                    extract(day FROM d)::smallint,
                    extract(month FROM d)::smallint,
                    trim(to_char(d, 'Month')),
                    extract(quarter FROM d)::smallint,
                    extract(year FROM d)::smallint,
                    extract(isodow FROM d)::smallint,
                    trim(to_char(d, 'Day')),
                    extract(isodow FROM d) IN (6, 7)
                FROM dates
                WHERE d IS NOT NULL
                ON CONFLICT (full_date) DO NOTHING
                """,
                (run_id, run_id, run_id, run_id, run_id),
            )

            _execute(
                cur,
                """
                INSERT INTO gold.dim_transaction_type (txn_type)
                SELECT DISTINCT txn_type
                FROM silver.transaction_working
                WHERE run_id = %s
                  AND txn_type IS NOT NULL
                ON CONFLICT (txn_type) DO NOTHING
                """,
                (run_id,),
            )

            _execute(
                cur,
                """
                INSERT INTO gold.dim_source_system (source_system_id, name)
                SELECT source_system_id, name
                FROM meta.source_system

                UNION ALL

                SELECT 1, 'operational'
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM meta.source_system
                    WHERE source_system_id = 1
                )
                ON CONFLICT (source_system_id)
                DO UPDATE SET name = EXCLUDED.name
                """,
            )

            _execute(
                cur,
                """
                INSERT INTO gold.dim_settlement_status (settlement_status)
                SELECT DISTINCT settlement_status
                FROM silver.settlement_working
                WHERE run_id = %s
                  AND settlement_status IS NOT NULL
                ON CONFLICT (settlement_status) DO NOTHING
                """,
                (run_id,),
            )

            _execute(
                cur,
                """
                INSERT INTO gold.dim_reconciliation_status (status, is_exception)
                SELECT DISTINCT
                    primary_status,
                    primary_status <> 'MATCHED'
                FROM recon.reconciliation_result
                WHERE run_id = %s
                  AND primary_status IS NOT NULL
                ON CONFLICT (status)
                DO UPDATE SET is_exception = EXCLUDED.is_exception
                """,
                (run_id,),
            )

            _execute(
                cur,
                """
                INSERT INTO gold.dim_severity (severity, rank)
                VALUES
                    ('Critical', 1),
                    ('High', 2),
                    ('Medium', 3),
                    ('Low', 4)
                ON CONFLICT (severity)
                DO UPDATE SET rank = EXCLUDED.rank
                """,
            )

            _execute(
                cur,
                """
                INSERT INTO gold.dim_dq_rule (
                    rule_sk,
                    rule_key,
                    config_version,
                    rule_name,
                    dimension,
                    target_dataset
                )
                SELECT
                    rule_sk,
                    rule_key,
                    config_version,
                    rule_name,
                    dimension,
                    target_dataset
                FROM dq.data_quality_rule
                ON CONFLICT (rule_sk)
                DO UPDATE SET
                    rule_key = EXCLUDED.rule_key,
                    config_version = EXCLUDED.config_version,
                    rule_name = EXCLUDED.rule_name,
                    dimension = EXCLUDED.dimension,
                    target_dataset = EXCLUDED.target_dataset
                """,
            )

            for table in (
                "gold.fact_early_warning",
                "gold.fact_dq_result",
                "gold.fact_reconciliation_exception",
                "gold.fact_reconciliation_case",
                "gold.fact_settlement",
                "gold.fact_transaction",
                "gold.fact_pipeline_run",
            ):
                cur.execute(f"DELETE FROM {table} WHERE run_id = %s", (run_id,))

            _execute(
                cur,
                """
                INSERT INTO gold.fact_transaction (
                    run_id,
                    transaction_date_key,
                    transaction_type_key,
                    source_system_key,
                    transaction_id,
                    amount,
                    transaction_count
                )
                SELECT
                    tw.run_id,
                    dd.date_key,
                    dtt.transaction_type_key,
                    dss.source_system_key,
                    tw.transaction_id,
                    tw.amount,
                    1
                FROM silver.transaction_working tw
                JOIN gold.dim_date dd
                  ON dd.full_date = tw.transaction_date
                LEFT JOIN gold.dim_transaction_type dtt
                  ON dtt.txn_type = tw.txn_type
                LEFT JOIN gold.dim_source_system dss
                  ON dss.source_system_id = 1
                WHERE tw.run_id = %s
                """,
                (run_id,),
            )

            if fail_after == "fact_transaction":
                raise RuntimeError(
                    "FORCED_GOLD_ROLLBACK_TEST after fact_transaction"
                )

            _execute(
                cur,
                """
                WITH txn_lookup AS (
                    SELECT
                        transaction_id,
                        min(transaction_datetime) AS transaction_datetime
                    FROM silver.transaction_working
                    WHERE run_id = %s
                    GROUP BY transaction_id
                ),
                recon_sla AS (
                    SELECT
                        rr.settlement_id,
                        bool_or(
                            re.exception_type IN (
                                'LATE_SETTLEMENT',
                                'PENDING_BEYOND_SLA',
                                'SETTLEMENT_FAILED'
                            )
                        ) AS has_sla_failure
                    FROM recon.reconciliation_result rr
                    LEFT JOIN recon.reconciliation_exception re
                      ON re.reconciliation_id = rr.reconciliation_id
                     AND re.run_id = rr.run_id
                    WHERE rr.run_id = %s
                      AND rr.settlement_id IS NOT NULL
                    GROUP BY rr.settlement_id
                )
                INSERT INTO gold.fact_settlement (
                    run_id,
                    transaction_date_key,
                    settlement_date_key,
                    settlement_status_key,
                    source_system_key,
                    settlement_id,
                    transaction_id,
                    settlement_batch_id,
                    original_amount,
                    settled_amount,
                    settlement_lag_hours,
                    sla_compliant,
                    settlement_count
                )
                SELECT
                    sw.run_id,
                    txd.date_key,
                    sdd.date_key,
                    dss.settlement_status_key,
                    NULL,
                    sw.settlement_id,
                    sw.transaction_id,
                    sw.settlement_batch_id,
                    sw.original_amount,
                    sw.settled_amount,
                    CASE
                        WHEN tx.transaction_datetime IS NULL
                          OR sw.settlement_datetime IS NULL
                        THEN NULL
                        ELSE extract(
                            epoch FROM (
                                sw.settlement_datetime - tx.transaction_datetime
                            )
                        ) / 3600.0
                    END,
                    CASE
                        WHEN rs.settlement_id IS NULL THEN NULL
                        ELSE NOT coalesce(rs.has_sla_failure, false)
                    END,
                    1
                FROM silver.settlement_working sw
                LEFT JOIN txn_lookup tx
                  ON tx.transaction_id = sw.transaction_id
                LEFT JOIN gold.dim_date txd
                  ON txd.full_date = tx.transaction_datetime::date
                LEFT JOIN gold.dim_date sdd
                  ON sdd.full_date = sw.settlement_date
                LEFT JOIN gold.dim_settlement_status dss
                  ON dss.settlement_status = sw.settlement_status
                LEFT JOIN recon_sla rs
                  ON rs.settlement_id = sw.settlement_id
                WHERE sw.run_id = %s
                """,
                (run_id, run_id, run_id),
            )

            _execute(
                cur,
                """
                WITH txn_type AS (
                    SELECT
                        transaction_id,
                        min(txn_type) AS txn_type
                    FROM silver.transaction_working
                    WHERE run_id = %s
                    GROUP BY transaction_id
                )
                INSERT INTO gold.fact_reconciliation_case (
                    run_id,
                    evaluation_date_key,
                    reconciliation_status_key,
                    transaction_type_key,
                    reconciliation_id,
                    transaction_id,
                    value_at_risk,
                    is_matched,
                    case_count
                )
                SELECT
                    rr.run_id,
                    dd.date_key,
                    drs.reconciliation_status_key,
                    dtt.transaction_type_key,
                    rr.reconciliation_id,
                    rr.transaction_id,
                    rr.value_at_risk,
                    rr.primary_status = 'MATCHED',
                    1
                FROM recon.reconciliation_result rr
                JOIN gold.dim_date dd
                  ON dd.full_date = rr.evaluated_at::date
                JOIN gold.dim_reconciliation_status drs
                  ON drs.status = rr.primary_status
                LEFT JOIN txn_type tt
                  ON tt.transaction_id = rr.transaction_id
                LEFT JOIN gold.dim_transaction_type dtt
                  ON dtt.txn_type = tt.txn_type
                WHERE rr.run_id = %s
                """,
                (run_id, run_id),
            )

            _execute(
                cur,
                """
                WITH participant_counts AS (
                    SELECT
                        ep.recon_exception_id,
                        count(*)::integer AS participant_row_count
                    FROM recon.reconciliation_exception_participant ep
                    JOIN recon.reconciliation_exception re
                      ON re.recon_exception_id = ep.recon_exception_id
                    WHERE re.run_id = %s
                    GROUP BY ep.recon_exception_id
                )
                INSERT INTO gold.fact_reconciliation_exception (
                    run_id,
                    evaluation_date_key,
                    reconciliation_status_key,
                    severity_key,
                    reconciliation_id,
                    participant_row_count,
                    excess_duplicate_count,
                    exception_count
                )
                SELECT
                    re.run_id,
                    dd.date_key,
                    drs.reconciliation_status_key,
                    ds.severity_key,
                    re.reconciliation_id,
                    coalesce(pc.participant_row_count, 0),
                    CASE
                        WHEN re.exception_type IN (
                            'DUPLICATE_TRANSACTION',
                            'DUPLICATE_SETTLEMENT'
                        )
                        THEN greatest(coalesce(pc.participant_row_count, 0) - 1, 0)
                        ELSE 0
                    END,
                    1
                FROM recon.reconciliation_exception re
                JOIN gold.dim_date dd
                  ON dd.full_date = re.detected_at::date
                JOIN gold.dim_reconciliation_status drs
                  ON drs.status = re.exception_type
                LEFT JOIN gold.dim_severity ds
                  ON lower(ds.severity) = lower(re.severity_snapshot)
                LEFT JOIN participant_counts pc
                  ON pc.recon_exception_id = re.recon_exception_id
                WHERE re.run_id = %s
                """,
                (run_id, run_id),
            )

            _execute(
                cur,
                """
                INSERT INTO gold.fact_dq_result (
                    run_id,
                    business_date_key,
                    dq_rule_key,
                    severity_key,
                    records_evaluated,
                    records_failed,
                    failure_rate,
                    pass_fail
                )
                SELECT
                    dqr.run_id,
                    dd.date_key,
                    gdr.dq_rule_key,
                    ds.severity_key,
                    dqr.records_evaluated,
                    dqr.records_failed,
                    dqr.failure_rate,
                    dqr.pass_fail
                FROM dq.data_quality_result dqr
                JOIN meta.pipeline_run pr
                  ON pr.run_id = dqr.run_id
                JOIN gold.dim_date dd
                  ON dd.full_date = pr.business_date
                JOIN dq.data_quality_rule r
                  ON r.rule_sk = dqr.rule_sk
                JOIN gold.dim_dq_rule gdr
                  ON gdr.rule_sk = r.rule_sk
                LEFT JOIN gold.dim_severity ds
                  ON lower(ds.severity) = lower(r.severity)
                WHERE dqr.run_id = %s
                """,
                (run_id,),
            )

            _execute(
                cur,
                """
                INSERT INTO gold.fact_early_warning (
                    run_id,
                    business_date_key,
                    severity_key,
                    metric,
                    monitoring_status,
                    actual_value,
                    baseline_value,
                    expected_low,
                    expected_high,
                    history_observation_count
                )
                SELECT
                    ew.run_id,
                    dd.date_key,
                    ds.severity_key,
                    ew.metric,
                    ew.monitoring_status,
                    ew.actual_value,
                    ew.baseline_value,
                    ew.expected_low,
                    ew.expected_high,
                    ew.history_observation_count
                FROM dq.early_warning_result ew
                JOIN gold.dim_date dd
                  ON dd.full_date = ew.business_date
                LEFT JOIN gold.dim_severity ds
                  ON lower(ds.severity) = lower(ew.severity)
                WHERE ew.run_id = %s
                """,
                (run_id,),
            )

            _execute(
                cur,
                """
                INSERT INTO gold.fact_pipeline_run (
                    run_id,
                    run_date_key,
                    success_flag,
                    duration_seconds,
                    eligible_count,
                    evaluated_count,
                    deferred_within_sla_count
                )
                SELECT
                    pr.run_id,
                    dd.date_key,
                    (
                        pr.status = 'SUCCESS'
                        OR rr.status = 'SUCCESS'
                    ),
                    CASE
                        WHEN coalesce(pr.ended_at, rr.executed_at) IS NULL
                        THEN NULL
                        ELSE extract(
                            epoch FROM (
                                coalesce(pr.ended_at, rr.executed_at)
                                - pr.started_at
                            )
                        )
                    END,
                    rr.eligible_count,
                    rr.evaluated_count,
                    rr.deferred_within_sla_count
                FROM meta.pipeline_run pr
                JOIN gold.dim_date dd
                  ON dd.full_date = pr.business_date
                LEFT JOIN LATERAL (
                    SELECT
                        eligible_count,
                        evaluated_count,
                        deferred_within_sla_count,
                        status,
                        executed_at
                    FROM recon.reconciliation_run rrun
                    WHERE rrun.run_id = pr.run_id
                    ORDER BY rrun.reconciliation_run_id DESC
                    LIMIT 1
                ) rr ON true
                WHERE pr.run_id = %s
                """,
                (run_id,),
            )

            counts = {
                "fact_transaction": _count(cur, "gold.fact_transaction", run_id),
                "fact_settlement": _count(cur, "gold.fact_settlement", run_id),
                "fact_reconciliation_case": _count(
                    cur, "gold.fact_reconciliation_case", run_id
                ),
                "fact_reconciliation_exception": _count(
                    cur, "gold.fact_reconciliation_exception", run_id
                ),
                "fact_dq_result": _count(cur, "gold.fact_dq_result", run_id),
                "fact_pipeline_run": _count(cur, "gold.fact_pipeline_run", run_id),
                "fact_early_warning": _count(
                    cur, "gold.fact_early_warning", run_id
                ),
            }

        conn.commit()
        logger.info("Gold build complete for run_id=%s: %s", run_id, counts)
        return counts

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description="Build ReconcileIQ Gold layer")
    parser.add_argument("--run-id", type=int, required=True)
    parser.add_argument("--db", default=DEFAULT_DB)
    parser.add_argument("--role", default=None)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO)

    counts = build_gold(
        run_id=args.run_id,
        db_connection_string=args.db,
        execution_role=args.role,
    )

    print(f"GOLD_BUILD_RUN_ID={args.run_id}")
    for name, count in counts.items():
        print(f"{name}={count}")


if __name__ == "__main__":
    main()
