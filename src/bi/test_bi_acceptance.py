from decimal import Decimal
from pathlib import Path

import psycopg2
import pytest


DB = "dbname=reconcileiq user=hema"
ROLE = "reconcileiq_bi"
RUN_ID = 12

BI_VIEWS = (
    "gold.v_bi_run_summary",
    "gold.v_bi_reconciliation_status",
    "gold.v_bi_reconciliation_exception",
    "gold.v_bi_dq_rule_performance",
    "gold.v_bi_early_warning",
    "gold.v_bi_transaction_daily",
    "gold.v_bi_settlement_daily",
)

EXPECTED_INDEXES = (
    "gold.ix_gold_fact_transaction_run_date",
    "gold.ix_gold_fact_settlement_run_date_status",
    "gold.ix_gold_fact_recon_case_run_status",
    "gold.ix_gold_fact_recon_exception_run_status",
    "gold.ix_gold_fact_dq_result_run_rule",
    "gold.ix_gold_fact_early_warning_run",
)


def _fetchone(statement, params=None):
    conn = psycopg2.connect(DB)

    try:
        with conn.cursor() as cur:
            cur.execute(statement, params)
            return cur.fetchone()
    finally:
        conn.close()


def _fetchall(statement, params=None):
    conn = psycopg2.connect(DB)

    try:
        with conn.cursor() as cur:
            cur.execute(statement, params)
            return cur.fetchall()
    finally:
        conn.close()


def assert_denied(statement):
    conn = psycopg2.connect(DB)

    try:
        with conn.cursor() as cur:
            cur.execute("SET ROLE reconcileiq_bi")

            with pytest.raises(
                psycopg2.errors.InsufficientPrivilege
            ):
                cur.execute(statement)
    finally:
        conn.rollback()
        conn.close()


def test_phase17_bi_acceptance():
    ddl = Path("sql/ddl/15_bi_serving.sql").read_text().lower()
    contract = Path(
        "docs/powerbi_model_contract.md"
    ).read_text().lower()

    for view in BI_VIEWS:
        assert view in contract

    for required_text in (
        "transactions =",
        "settlements =",
        "reconciliation cases =",
        "exception rate =",
        "exception value at risk =",
        "dq failure rate =",
        "sla compliance rate =",
        "flagged metrics =",
        "transactions = 1,030,493",
        "settlements = 806,760",
        "exception value at risk = 1,099,249,633.01",
        "failed = 1,000",
        "pending = 1,000",
    ):
        assert required_text in contract

    for forbidden in (
        "meta.anomaly_ground_truth",
        "meta.anomaly_ground_truth_ref",
        "silver.transaction_baseline",
        "silver.transaction_working",
    ):
        assert forbidden not in contract

    for view in BI_VIEWS:
        assert f"create or replace view {view}" in ddl

    role_attributes = _fetchone(
        """
        SELECT
            rolsuper,
            rolcreaterole,
            rolcreatedb,
            rolcanlogin,
            rolbypassrls
        FROM pg_roles
        WHERE rolname = %s
        """,
        (ROLE,),
    )

    assert role_attributes == (
        False,
        False,
        False,
        False,
        False,
    )

    schema_privileges = _fetchone(
        """
        SELECT
            has_schema_privilege(%s, 'gold', 'USAGE'),
            has_schema_privilege(%s, 'bronze', 'USAGE'),
            has_schema_privilege(%s, 'silver', 'USAGE'),
            has_schema_privilege(%s, 'dq', 'USAGE'),
            has_schema_privilege(%s, 'recon', 'USAGE'),
            has_schema_privilege(%s, 'meta', 'USAGE'),
            has_schema_privilege(%s, 'ai', 'USAGE')
        """,
        (ROLE,) * 7,
    )

    assert schema_privileges == (
        True,
        False,
        False,
        False,
        False,
        False,
        False,
    )

    for view in BI_VIEWS:
        assert _fetchone(
            "SELECT has_table_privilege(%s, %s, 'SELECT')",
            (ROLE, view),
        )[0] is True

    for table in (
        "gold.fact_transaction",
        "gold.fact_settlement",
        "gold.fact_reconciliation_case",
        "gold.fact_reconciliation_exception",
        "gold.fact_dq_result",
        "gold.fact_pipeline_run",
        "gold.fact_early_warning",
        "silver.transaction_baseline",
        "silver.transaction_working",
        "meta.anomaly_ground_truth",
        "meta.anomaly_ground_truth_ref",
        "dq.data_quality_result",
        "recon.reconciliation_result",
        "ai.evidence_bundle",
    ):
        assert _fetchone(
            "SELECT has_table_privilege(%s, %s, 'SELECT')",
            (ROLE, table),
        )[0] is False

    for index_name in EXPECTED_INDEXES:
        assert _fetchone(
            "SELECT to_regclass(%s) IS NOT NULL",
            (index_name,),
        )[0] is True

    for view in BI_VIEWS:
        view_schema, view_name = view.split(".", 1)

        dependencies = _fetchall(
            """
            SELECT DISTINCT
                table_schema,
                table_name
            FROM information_schema.view_table_usage
            WHERE view_schema = %s
              AND view_name = %s
            ORDER BY table_schema, table_name
            """,
            (view_schema, view_name),
        )

        assert dependencies
        assert {
            schema
            for schema, _ in dependencies
        } == {"gold"}

    assert_denied(
        "SELECT count(*) FROM gold.fact_transaction"
    )
    assert_denied(
        "SELECT count(*) FROM silver.transaction_working"
    )
    assert_denied(
        "SELECT count(*) FROM meta.anomaly_ground_truth"
    )
    assert_denied(
        "SELECT count(*) FROM dq.data_quality_result"
    )
    assert_denied(
        "SELECT count(*) FROM recon.reconciliation_result"
    )
    assert_denied(
        "SELECT count(*) FROM ai.evidence_bundle"
    )
    assert_denied(
        "DELETE FROM gold.fact_pipeline_run WHERE false"
    )

    conn = psycopg2.connect(DB)

    try:
        with conn.cursor() as cur:
            cur.execute("SET ROLE reconcileiq_bi")

            for view in BI_VIEWS:
                cur.execute(
                    f"SELECT 1 FROM {view} LIMIT 1"
                )
                assert cur.fetchone() is not None
    finally:
        conn.rollback()
        conn.close()

    summary = _fetchone(
        """
        SELECT
            transaction_rows,
            settlement_rows,
            reconciliation_cases,
            matched_cases,
            exception_cases,
            exception_value_at_risk,
            dq_failed_records,
            dq_rules_failed,
            flagged_early_warnings
        FROM gold.v_bi_run_summary
        WHERE run_id = %s
        """,
        (RUN_ID,),
    )

    assert summary == (
        1_030_493,
        806_760,
        806_760,
        798_760,
        8_000,
        Decimal("1099249633.01"),
        5_000,
        4,
        0,
    )

    status_rows = _fetchall(
        """
        SELECT
            reconciliation_status,
            sum(case_count)::bigint
        FROM gold.v_bi_reconciliation_status
        WHERE run_id = %s
        GROUP BY reconciliation_status
        ORDER BY reconciliation_status
        """,
        (RUN_ID,),
    )

    status_counts = dict(status_rows)

    assert status_counts == {
        "AMOUNT_MISMATCH": 1000,
        "DUPLICATE_SETTLEMENT": 1000,
        "DUPLICATE_TRANSACTION": 1000,
        "INVALID_REFERENCE": 500,
        "LATE_SETTLEMENT": 1000,
        "MATCHED": 798760,
        "MISSING_SETTLEMENT": 1000,
        "ORPHAN_SETTLEMENT": 500,
        "PENDING_BEYOND_SLA": 1000,
        "SETTLEMENT_FAILED": 1000,
    }

    exception_metrics = _fetchone(
        """
        SELECT
            count(*)::bigint,
            count(DISTINCT reconciliation_id)::bigint,
            sum(exception_count)::bigint,
            sum(participant_row_count)::bigint
        FROM gold.v_bi_reconciliation_exception
        WHERE run_id = %s
        """,
        (RUN_ID,),
    )

    assert exception_metrics == (
        8_000,
        8_000,
        8_000,
        14_000,
    )

    dq_metrics = _fetchone(
        """
        SELECT
            count(*)::bigint,
            sum(records_failed)::bigint,
            count(*) FILTER (
                WHERE NOT pass_fail
            )::bigint
        FROM gold.v_bi_dq_rule_performance
        WHERE run_id = %s
        """,
        (RUN_ID,),
    )

    assert dq_metrics == (
        12,
        5_000,
        4,
    )

    early_warning_metrics = _fetchone(
        """
        SELECT
            count(*)::bigint,
            count(*) FILTER (
                WHERE monitoring_status = 'FLAGGED'
            )::bigint
        FROM gold.v_bi_early_warning
        WHERE run_id = %s
        """,
        (RUN_ID,),
    )

    assert early_warning_metrics == (
        3,
        0,
    )

    transaction_total = _fetchone(
        """
        SELECT sum(transaction_count)::bigint
        FROM gold.v_bi_transaction_daily
        WHERE run_id = %s
        """,
        (RUN_ID,),
    )[0]

    settlement_total = _fetchone(
        """
        SELECT sum(settlement_count)::bigint
        FROM gold.v_bi_settlement_daily
        WHERE run_id = %s
        """,
        (RUN_ID,),
    )[0]

    assert transaction_total == 1_030_493
    assert settlement_total == 806_760
