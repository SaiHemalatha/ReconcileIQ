from pathlib import Path

import psycopg2
import pytest

from src.ui import data_access


DB = "dbname=reconcileiq user=hema"
ROLE = "reconcileiq_streamlit"
RUN_ID = 12


def assert_denied(statement):
    conn = psycopg2.connect(DB)

    try:
        with conn.cursor() as cur:
            cur.execute("SET ROLE reconcileiq_streamlit")

            with pytest.raises(
                psycopg2.errors.InsufficientPrivilege
            ):
                cur.execute(statement)

    finally:
        conn.rollback()
        conn.close()


def test_phase16_streamlit_acceptance():
    ui_source = (
        Path("src/ui/app.py").read_text().lower()
        + Path("src/ui/data_access.py").read_text().lower()
    )

    for forbidden in (
        "meta.anomaly_ground_truth",
        "meta.anomaly_ground_truth_ref",
        "silver.transaction_baseline",
        "silver.settlement_baseline",
        "silver.transaction_working",
        "silver.settlement_working",
    ):
        assert forbidden not in ui_source

    app_source = Path("src/ui/app.py").read_text()

    for tab_name in (
        "Overview",
        "Reconciliation",
        "Data Quality",
        "AI Evidence",
        "Copilot",
    ):
        assert f'"{tab_name}"' in app_source

    assert (
        'STREAMLIT_ROLE = "reconcileiq_streamlit"'
        in app_source
    )
    assert (
        'COPILOT_ROLE = "reconcileiq_copilot"'
        in app_source
    )

    requirements = Path("requirements.txt").read_text()
    assert "streamlit==1.61.1" in requirements

    role_attributes = _fetchone(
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

    privileges = _fetchone(
        """
        SELECT
            has_schema_privilege(%s, 'gold', 'USAGE'),
            has_schema_privilege(%s, 'dq', 'USAGE'),
            has_schema_privilege(%s, 'recon', 'USAGE'),
            has_schema_privilege(%s, 'ai', 'USAGE'),
            has_schema_privilege(%s, 'silver', 'USAGE'),
            has_schema_privilege(%s, 'meta', 'USAGE'),

            has_table_privilege(
                %s,
                'gold.fact_reconciliation_case',
                'SELECT'
            ),
            has_table_privilege(
                %s,
                'recon.reconciliation_result',
                'SELECT'
            ),
            has_table_privilege(
                %s,
                'dq.data_quality_result',
                'SELECT'
            ),
            has_table_privilege(
                %s,
                'ai.evidence_bundle',
                'SELECT'
            ),

            has_table_privilege(
                %s,
                'meta.anomaly_ground_truth',
                'SELECT'
            ),
            has_table_privilege(
                %s,
                'silver.transaction_baseline',
                'SELECT'
            )
        """,
        (ROLE,) * 12,
    )

    assert privileges == (
        True,
        True,
        True,
        True,
        False,
        False,
        True,
        True,
        True,
        True,
        False,
        False,
    )

    assert_denied(
        "SELECT count(*) FROM meta.anomaly_ground_truth"
    )
    assert_denied(
        "SELECT count(*) FROM silver.transaction_baseline"
    )
    assert_denied(
        """
        INSERT INTO ai.evidence_bundle (
            bundle_hash,
            run_id,
            business_date,
            scope_description,
            payload
        )
        VALUES (
            repeat('0', 64),
            12,
            DATE '2024-01-01',
            'forbidden',
            '{}'::jsonb
        )
        """
    )
    assert_denied(
        """
        UPDATE gold.fact_reconciliation_case
        SET case_count = case_count
        WHERE false
        """
    )

    runs = data_access.list_runs(
        DB,
        ROLE,
    )

    assert not runs.empty
    assert RUN_ID in runs["run_id"].astype(int).tolist()

    overview = data_access.overview_metrics(
        RUN_ID,
        DB,
        ROLE,
    )

    assert len(overview) == 1

    row = overview.iloc[0]

    assert int(row["transaction_rows"]) == 1_030_493
    assert int(row["settlement_rows"]) == 806_760
    assert int(row["reconciliation_cases"]) == 806_760
    assert int(row["matched_cases"]) == 798_760
    assert int(row["exception_cases"]) == 8_000
    assert int(row["dq_failed_records"]) == 5_000
    assert int(row["flagged_early_warnings"]) == 0

    statuses = data_access.reconciliation_statuses(
        RUN_ID,
        DB,
        ROLE,
    )

    status_counts = {
        row.status: int(row.case_count)
        for row in statuses.itertuples()
    }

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

    exceptions = data_access.reconciliation_exceptions(
        RUN_ID,
        100,
        DB,
        ROLE,
    )

    assert len(exceptions) == 100
    assert exceptions["reconciliation_id"].notna().all()

    recon_id = int(
        exceptions.iloc[0]["reconciliation_id"]
    )

    detail = data_access.reconciliation_case_detail(
        recon_id,
        DB,
        ROLE,
    )

    assert len(detail["case"]) == 1
    assert not detail["exceptions"].empty
    assert not detail["participants"].empty

    dq = data_access.dq_results(
        RUN_ID,
        DB,
        ROLE,
    )

    assert len(dq) == 12
    assert int(dq["records_failed"].sum()) == 5_000

    early_warning = data_access.early_warning_results(
        RUN_ID,
        DB,
        ROLE,
    )

    assert len(early_warning) == 3
    assert set(early_warning["monitoring_status"]) == {
        "INSUFFICIENT_HISTORY"
    }

    evidence = data_access.evidence_summary(
        RUN_ID,
        DB,
        ROLE,
    )

    evidence_counts = {
        row.evidence_scope: int(row.bundle_count)
        for row in evidence.itertuples()
    }

    assert evidence_counts == {
        "DQ rule": 12,
        "Reconciliation exception": 8000,
        "Run summary": 1,
    }

    run_bundles = data_access.evidence_bundle_choices(
        RUN_ID,
        "run_summary",
        10,
        DB,
        ROLE,
    )

    assert len(run_bundles) == 1

    evidence_id = int(
        run_bundles.iloc[0]["evidence_bundle_id"]
    )

    bundle = data_access.evidence_bundle_detail(
        evidence_id,
        DB,
        ROLE,
    )

    assert len(bundle) == 1
    assert bundle.iloc[0]["payload"]["scope"]["type"] == (
        "run_summary"
    )


def _fetchone(statement, params=()):
    with psycopg2.connect(DB) as conn:
        with conn.cursor() as cur:
            cur.execute(statement, params)
            return cur.fetchone()
