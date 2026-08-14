from pathlib import Path

import psycopg2
import pytest

from src.gold.gold_layer import build_gold


DB = "dbname=reconcileiq user=hema"
RUN_ID = 12
ROLE = "reconcileiq_gold"

EXPECTED_COUNTS = {
    "fact_transaction": 1_030_493,
    "fact_settlement": 806_760,
    "fact_reconciliation_case": 806_760,
    "fact_reconciliation_exception": 8_000,
    "fact_dq_result": 12,
    "fact_pipeline_run": 1,
    "fact_early_warning": 3,
}

EXPECTED_STATUSES = {
    "AMOUNT_MISMATCH": 1_000,
    "DUPLICATE_SETTLEMENT": 1_000,
    "DUPLICATE_TRANSACTION": 1_000,
    "INVALID_REFERENCE": 500,
    "LATE_SETTLEMENT": 1_000,
    "MATCHED": 798_760,
    "MISSING_SETTLEMENT": 1_000,
    "ORPHAN_SETTLEMENT": 500,
    "PENDING_BEYOND_SLA": 1_000,
    "SETTLEMENT_FAILED": 1_000,
}


def query_one(sql, params=()):
    with psycopg2.connect(DB) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()


def query_all(sql, params=()):
    with psycopg2.connect(DB) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()


def assert_denied(sql):
    conn = psycopg2.connect(DB)
    try:
        with conn.cursor() as cur:
            cur.execute("SET ROLE reconcileiq_gold")
            with pytest.raises(psycopg2.errors.InsufficientPrivilege):
                cur.execute(sql)
    finally:
        conn.rollback()
        conn.close()


def fact_snapshot():
    return query_one(
        """
        SELECT
            (SELECT count(*) FROM gold.fact_transaction WHERE run_id=%s),
            (SELECT max(fact_transaction_id)
             FROM gold.fact_transaction WHERE run_id=%s),

            (SELECT count(*) FROM gold.fact_settlement WHERE run_id=%s),
            (SELECT max(fact_settlement_id)
             FROM gold.fact_settlement WHERE run_id=%s),

            (SELECT count(*)
             FROM gold.fact_reconciliation_case WHERE run_id=%s),

            (SELECT count(*)
             FROM gold.fact_reconciliation_exception WHERE run_id=%s),

            (SELECT count(*) FROM gold.fact_dq_result WHERE run_id=%s),

            (SELECT count(*) FROM gold.fact_pipeline_run WHERE run_id=%s),

            (SELECT count(*) FROM gold.fact_early_warning WHERE run_id=%s)
        """,
        (
            RUN_ID, RUN_ID,
            RUN_ID, RUN_ID,
            RUN_ID,
            RUN_ID,
            RUN_ID,
            RUN_ID,
            RUN_ID,
        ),
    )


def test_phase12_gold_acceptance():
    source = Path("src/gold/gold_layer.py").read_text().lower()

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

    first = build_gold(
        RUN_ID,
        DB,
        execution_role=ROLE,
    )
    assert first == EXPECTED_COUNTS

    retry = build_gold(
        RUN_ID,
        DB,
        execution_role=ROLE,
    )
    assert retry == EXPECTED_COUNTS

    source_vs_gold = query_all(
        """
        SELECT source_name, source_count, gold_count
        FROM (
            SELECT
                'transaction' AS source_name,
                (SELECT count(*)
                 FROM silver.transaction_working
                 WHERE run_id=%s) AS source_count,
                (SELECT count(*)
                 FROM gold.fact_transaction
                 WHERE run_id=%s) AS gold_count

            UNION ALL

            SELECT
                'settlement',
                (SELECT count(*)
                 FROM silver.settlement_working
                 WHERE run_id=%s),
                (SELECT count(*)
                 FROM gold.fact_settlement
                 WHERE run_id=%s)

            UNION ALL

            SELECT
                'reconciliation',
                (SELECT count(*)
                 FROM recon.reconciliation_result
                 WHERE run_id=%s),
                (SELECT count(*)
                 FROM gold.fact_reconciliation_case
                 WHERE run_id=%s)

            UNION ALL

            SELECT
                'reconciliation_exception',
                (SELECT count(*)
                 FROM recon.reconciliation_exception
                 WHERE run_id=%s),
                (SELECT count(*)
                 FROM gold.fact_reconciliation_exception
                 WHERE run_id=%s)

            UNION ALL

            SELECT
                'dq',
                (SELECT count(*)
                 FROM dq.data_quality_result
                 WHERE run_id=%s),
                (SELECT count(*)
                 FROM gold.fact_dq_result
                 WHERE run_id=%s)

            UNION ALL

            SELECT
                'early_warning',
                (SELECT count(*)
                 FROM dq.early_warning_result
                 WHERE run_id=%s),
                (SELECT count(*)
                 FROM gold.fact_early_warning
                 WHERE run_id=%s)
        ) q
        ORDER BY source_name
        """,
        (RUN_ID,) * 12,
    )

    for _, source_count, gold_count in source_vs_gold:
        assert source_count == gold_count

    statuses = dict(
        query_all(
            """
            SELECT drs.status, count(*)
            FROM gold.fact_reconciliation_case f
            JOIN gold.dim_reconciliation_status drs
              ON drs.reconciliation_status_key =
                 f.reconciliation_status_key
            WHERE f.run_id=%s
            GROUP BY drs.status
            """,
            (RUN_ID,),
        )
    )
    assert statuses == EXPECTED_STATUSES

    recon_kpis = query_one(
        """
        SELECT
            count(*),
            count(*) FILTER (WHERE is_matched),
            count(*) FILTER (WHERE NOT is_matched),
            sum(case_count)
        FROM gold.fact_reconciliation_case
        WHERE run_id=%s
        """,
        (RUN_ID,),
    )
    assert recon_kpis == (806_760, 798_760, 8_000, 806_760)

    participant_total, excess_duplicates = query_one(
        """
        SELECT
            sum(participant_row_count),
            sum(excess_duplicate_count)
        FROM gold.fact_reconciliation_exception
        WHERE run_id=%s
        """,
        (RUN_ID,),
    )
    assert participant_total == 14_000
    assert excess_duplicates == 2_000

    dq_failed_total, dq_rows = query_one(
        """
        SELECT
            sum(records_failed),
            count(*)
        FROM gold.fact_dq_result
        WHERE run_id=%s
        """,
        (RUN_ID,),
    )
    assert dq_failed_total == 5_000
    assert dq_rows == 12

    null_keys = query_one(
        """
        SELECT
            count(*) FILTER (
                WHERE transaction_date_key IS NULL
                   OR transaction_type_key IS NULL
                   OR source_system_key IS NULL
            )
        FROM gold.fact_transaction
        WHERE run_id=%s
        """,
        (RUN_ID,),
    )[0]
    assert null_keys == 0

    pipeline = query_one(
        """
        SELECT
            success_flag,
            eligible_count,
            evaluated_count,
            deferred_within_sla_count
        FROM gold.fact_pipeline_run
        WHERE run_id=%s
        """,
        (RUN_ID,),
    )
    assert pipeline == (True, 806_760, 806_760, 0)

    warning = query_all(
        """
        SELECT metric, monitoring_status
        FROM gold.fact_early_warning
        WHERE run_id=%s
        ORDER BY metric
        """,
        (RUN_ID,),
    )
    assert warning == [
        ("dq_failure_rate", "INSUFFICIENT_HISTORY"),
        ("settlement_volume", "INSUFFICIENT_HISTORY"),
        ("transaction_volume", "INSUFFICIENT_HISTORY"),
    ]

    before_failure = fact_snapshot()

    with pytest.raises(
        RuntimeError,
        match="FORCED_GOLD_ROLLBACK_TEST",
    ):
        build_gold(
            RUN_ID,
            DB,
            execution_role=ROLE,
            fail_after="fact_transaction",
        )

    after_failure = fact_snapshot()
    assert after_failure == before_failure
