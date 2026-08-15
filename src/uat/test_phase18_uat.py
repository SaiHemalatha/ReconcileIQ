from decimal import Decimal

import psycopg2

DB = "dbname=reconcileiq user=hema"
RUN_ID = 12


def fetchall(statement, params=()):
    with psycopg2.connect(DB) as conn:
        with conn.cursor() as cur:
            if params:
                cur.execute(statement, params)
            else:
                cur.execute(statement)
            return cur.fetchall()


def fetchone(statement, params=()):
    return fetchall(statement, params)[0]


def test_phase18_cross_layer_uat():
    failures = fetchall(
        """
        WITH checks(name, actual, expected) AS (
            SELECT 'silver_transaction_rows', count(*)::numeric, 1030493::numeric
            FROM silver.transaction_working WHERE run_id=%s
            UNION ALL
            SELECT 'silver_settlement_rows', count(*)::numeric, 806760::numeric
            FROM silver.settlement_working WHERE run_id=%s
            UNION ALL
            SELECT 'dq_rule_results', count(*)::numeric, 12::numeric
            FROM dq.data_quality_result WHERE run_id=%s
            UNION ALL
            SELECT 'dq_failed_records', coalesce(sum(records_failed),0)::numeric, 5000::numeric
            FROM dq.data_quality_result WHERE run_id=%s
            UNION ALL
            SELECT 'dq_exception_rows', count(*)::numeric, 5000::numeric
            FROM dq.data_quality_exception WHERE run_id=%s
            UNION ALL
            SELECT 'recon_cases', count(*)::numeric, 806760::numeric
            FROM recon.reconciliation_result WHERE run_id=%s
            UNION ALL
            SELECT 'recon_matched', count(*)::numeric, 798760::numeric
            FROM recon.reconciliation_result WHERE run_id=%s AND primary_status='MATCHED'
            UNION ALL
            SELECT 'recon_exceptions', count(*)::numeric, 8000::numeric
            FROM recon.reconciliation_exception WHERE run_id=%s
            UNION ALL
            SELECT 'recon_participants', count(*)::numeric, 1613520::numeric
            FROM recon.reconciliation_participant p
            JOIN recon.reconciliation_result r USING (reconciliation_id)
            WHERE r.run_id=%s
            UNION ALL
            SELECT 'recon_exception_bridge', count(*)::numeric, 14000::numeric
            FROM recon.reconciliation_exception_participant ep
            JOIN recon.reconciliation_exception e USING (recon_exception_id)
            WHERE e.run_id=%s
            UNION ALL
            SELECT 'gold_transactions', count(*)::numeric, 1030493::numeric
            FROM gold.fact_transaction WHERE run_id=%s
            UNION ALL
            SELECT 'gold_settlements', count(*)::numeric, 806760::numeric
            FROM gold.fact_settlement WHERE run_id=%s
            UNION ALL
            SELECT 'gold_recon_cases', count(*)::numeric, 806760::numeric
            FROM gold.fact_reconciliation_case WHERE run_id=%s
            UNION ALL
            SELECT 'gold_recon_exceptions', count(*)::numeric, 8000::numeric
            FROM gold.fact_reconciliation_exception WHERE run_id=%s
            UNION ALL
            SELECT 'ai_evidence_bundles', count(*)::numeric, 8013::numeric
            FROM ai.evidence_bundle WHERE run_id=%s
            UNION ALL
            SELECT 'ai_exception_bundles', count(*)::numeric, 8000::numeric
            FROM ai.evidence_bundle
            WHERE run_id=%s
              AND scope_description LIKE 'reconciliation_exception_case:%%'
            UNION ALL
            SELECT 'bi_transactions', coalesce(sum(transaction_count),0)::numeric, 1030493::numeric
            FROM gold.v_bi_transaction_daily WHERE run_id=%s
            UNION ALL
            SELECT 'bi_settlements', coalesce(sum(settlement_count),0)::numeric, 806760::numeric
            FROM gold.v_bi_settlement_daily WHERE run_id=%s
            UNION ALL
            SELECT 'bi_recon_cases', coalesce(sum(case_count),0)::numeric, 806760::numeric
            FROM gold.v_bi_reconciliation_status WHERE run_id=%s
            UNION ALL
            SELECT 'bi_exception_rows', coalesce(sum(exception_count),0)::numeric, 8000::numeric
            FROM gold.v_bi_reconciliation_exception WHERE run_id=%s
            UNION ALL
            SELECT 'bi_undated_failed', coalesce(sum(settlement_count),0)::numeric, 1000::numeric
            FROM gold.v_bi_settlement_daily
            WHERE run_id=%s AND settlement_date IS NULL AND settlement_status='FAILED'
            UNION ALL
            SELECT 'bi_undated_pending', coalesce(sum(settlement_count),0)::numeric, 1000::numeric
            FROM gold.v_bi_settlement_daily
            WHERE run_id=%s AND settlement_date IS NULL AND settlement_status='PENDING'
            UNION ALL
            SELECT 'exception_value_at_risk', exception_value_at_risk::numeric, 1099249633.01::numeric
            FROM gold.v_bi_run_summary WHERE run_id=%s
        )
        SELECT name, actual, expected
        FROM checks
        WHERE actual IS DISTINCT FROM expected
        ORDER BY name
        """,
        (RUN_ID,) * 23,
    )
    assert failures == []

    participant_shape_violations = fetchone(
        """
        WITH actual AS (
            SELECT
                r.primary_status,
                count(p.participant_id)::int AS participant_count,
                count(*) FILTER (WHERE p.feed_type='transaction')::int AS txn_count,
                count(*) FILTER (WHERE p.feed_type='settlement')::int AS stl_count,
                count(*)::bigint AS case_count
            FROM recon.reconciliation_result r
            LEFT JOIN recon.reconciliation_participant p
              ON p.reconciliation_id=r.reconciliation_id
            WHERE r.run_id=%s
            GROUP BY r.reconciliation_id, r.primary_status
        ),
        summarized AS (
            SELECT primary_status, participant_count, txn_count, stl_count, count(*)::bigint case_count
            FROM actual
            GROUP BY primary_status, participant_count, txn_count, stl_count
        ),
        expected(primary_status, participant_count, txn_count, stl_count, case_count) AS (
            VALUES
                ('MATCHED',2,1,1,798760::bigint),
                ('AMOUNT_MISMATCH',2,1,1,1000::bigint),
                ('DUPLICATE_SETTLEMENT',3,1,2,1000::bigint),
                ('DUPLICATE_TRANSACTION',3,2,1,1000::bigint),
                ('INVALID_REFERENCE',1,0,1,500::bigint),
                ('LATE_SETTLEMENT',2,1,1,1000::bigint),
                ('MISSING_SETTLEMENT',1,1,0,1000::bigint),
                ('ORPHAN_SETTLEMENT',1,0,1,500::bigint),
                ('PENDING_BEYOND_SLA',2,1,1,1000::bigint),
                ('SETTLEMENT_FAILED',2,1,1,1000::bigint)
        ),
        diff AS (
            (SELECT * FROM summarized EXCEPT SELECT * FROM expected)
            UNION ALL
            (SELECT * FROM expected EXCEPT SELECT * FROM summarized)
        )
        SELECT count(*) FROM diff
        """,
        (RUN_ID,),
    )[0]
    assert participant_shape_violations == 0

    bridge_shape_violations = fetchone(
        """
        WITH actual AS (
            SELECT
                e.exception_type,
                count(ep.participant_id)::int AS participant_count,
                count(*) FILTER (WHERE p.feed_type='transaction')::int AS txn_count,
                count(*) FILTER (WHERE p.feed_type='settlement')::int AS stl_count
            FROM recon.reconciliation_exception e
            LEFT JOIN recon.reconciliation_exception_participant ep
              ON ep.recon_exception_id=e.recon_exception_id
            LEFT JOIN recon.reconciliation_participant p
              ON p.participant_id=ep.participant_id
            WHERE e.run_id=%s
            GROUP BY e.recon_exception_id, e.exception_type
        ),
        summarized AS (
            SELECT exception_type, participant_count, txn_count, stl_count, count(*)::bigint case_count
            FROM actual
            GROUP BY exception_type, participant_count, txn_count, stl_count
        ),
        expected(exception_type, participant_count, txn_count, stl_count, case_count) AS (
            VALUES
                ('AMOUNT_MISMATCH',2,1,1,1000::bigint),
                ('DUPLICATE_SETTLEMENT',2,0,2,1000::bigint),
                ('DUPLICATE_TRANSACTION',2,2,0,1000::bigint),
                ('INVALID_REFERENCE',1,0,1,500::bigint),
                ('LATE_SETTLEMENT',2,1,1,1000::bigint),
                ('MISSING_SETTLEMENT',1,1,0,1000::bigint),
                ('ORPHAN_SETTLEMENT',1,0,1,500::bigint),
                ('PENDING_BEYOND_SLA',2,1,1,1000::bigint),
                ('SETTLEMENT_FAILED',2,1,1,1000::bigint)
        ),
        diff AS (
            (SELECT * FROM summarized EXCEPT SELECT * FROM expected)
            UNION ALL
            (SELECT * FROM expected EXCEPT SELECT * FROM summarized)
        )
        SELECT count(*) FROM diff
        """,
        (RUN_ID,),
    )[0]
    assert bridge_shape_violations == 0

    integrity = fetchone(
        """
        SELECT
            (SELECT count(*) FROM (
                SELECT reconciliation_id
                FROM recon.reconciliation_result
                WHERE run_id=%s
                GROUP BY reconciliation_id
                HAVING count(*)<>1
            ) x),
            (SELECT count(*)
             FROM recon.reconciliation_result r
             LEFT JOIN recon.reconciliation_exception e
               ON e.reconciliation_id=r.reconciliation_id AND e.run_id=r.run_id
             WHERE r.run_id=%s
               AND r.primary_status<>'MATCHED'
               AND e.recon_exception_id IS NULL),
            (SELECT count(*)
             FROM recon.reconciliation_exception e
             JOIN recon.reconciliation_result r
               ON r.reconciliation_id=e.reconciliation_id
             WHERE e.run_id=%s AND r.primary_status='MATCHED'),
            (SELECT count(*)
             FROM recon.reconciliation_exception_participant ep
             LEFT JOIN recon.reconciliation_exception e
               ON e.recon_exception_id=ep.recon_exception_id
             LEFT JOIN recon.reconciliation_participant p
               ON p.participant_id=ep.participant_id
             WHERE e.recon_exception_id IS NULL OR p.participant_id IS NULL),
            (SELECT count(*) FROM ai.evidence_bundle
             WHERE run_id=%s AND payload IS NULL),
            (SELECT count(*) FROM (
                SELECT bundle_hash
                FROM ai.evidence_bundle
                WHERE run_id=%s
                GROUP BY bundle_hash
                HAVING count(*)<>1
            ) x)
        """,
        (RUN_ID,) * 5,
    )
    assert integrity == (0, 0, 0, 0, 0, 0)

def test_phase18_gt_isolation_and_evaluator_boundary():
    from pathlib import Path

    from src.evaluation.evaluator import evaluate_run

    roles = fetchall(
        """
        SELECT
            rolname,
            rolsuper,
            rolcreaterole,
            rolcreatedb,
            rolcanlogin,
            rolbypassrls
        FROM pg_roles
        WHERE rolname LIKE 'reconcileiq_%'
        ORDER BY rolname
        """
    )

    assert {row[0] for row in roles} == {
        "reconcileiq_ai",
        "reconcileiq_bi",
        "reconcileiq_copilot",
        "reconcileiq_dq",
        "reconcileiq_etl",
        "reconcileiq_eval",
        "reconcileiq_gold",
        "reconcileiq_injector",
        "reconcileiq_readonly",
        "reconcileiq_recon",
        "reconcileiq_streamlit",
    }

    for row in roles:
        assert row[1:] == (False, False, False, False, False), row

    gt_privileges = fetchall(
        """
        SELECT
            r.rolname,
            has_table_privilege(
                r.rolname,
                'meta.anomaly_ground_truth',
                'SELECT'
            ),
            has_table_privilege(
                r.rolname,
                'meta.anomaly_ground_truth_ref',
                'SELECT'
            ),
            has_table_privilege(
                r.rolname,
                'meta.anomaly_ground_truth',
                'INSERT'
            ),
            has_table_privilege(
                r.rolname,
                'meta.anomaly_ground_truth_ref',
                'INSERT'
            )
        FROM pg_roles r
        WHERE r.rolname LIKE 'reconcileiq_%'
        ORDER BY r.rolname
        """
    )

    expected = {}
    for role, *_ in gt_privileges:
        expected[role] = (False, False, False, False)

    expected["reconcileiq_eval"] = (True, True, False, False)
    expected["reconcileiq_injector"] = (False, False, True, True)

    assert {
        role: tuple(privileges)
        for role, *privileges in gt_privileges
    } == expected

    evaluator_access = fetchone(
        """
        SELECT
            has_table_privilege(
                'reconcileiq_eval',
                'recon.reconciliation_result',
                'SELECT'
            ),
            has_table_privilege(
                'reconcileiq_eval',
                'recon.reconciliation_participant',
                'SELECT'
            ),
            has_table_privilege(
                'reconcileiq_eval',
                'ai.evidence_bundle',
                'SELECT'
            )
        """
    )
    assert evaluator_access == (True, True, True)

    allowed_gt_reference_files = {
        Path("src/evaluation/evaluator.py"),
        Path("src/phase9/anomaly_injector.py"),
        Path("src/phase9/db_preflight.py"),
    }

    found_gt_reference_files = set()
    for path in Path("src").rglob("*.py"):
        if "__pycache__" in path.parts:
            continue
        if "uat" in path.parts:
            continue
        if path.name.startswith("test_"):
            continue

        text = path.read_text().lower()
        if (
            "meta.anomaly_ground_truth" in text
            or "anomaly_ground_truth_ref" in text
        ):
            found_gt_reference_files.add(path)

    assert found_gt_reference_files <= allowed_gt_reference_files
    assert Path("src/evaluation/evaluator.py") in found_gt_reference_files
    assert Path("src/phase9/anomaly_injector.py") in found_gt_reference_files

    gt_counts = fetchone(
        """
        SELECT
            (SELECT count(*)
             FROM meta.anomaly_ground_truth
             WHERE run_id=%s),
            (SELECT count(*)
             FROM meta.anomaly_ground_truth_ref r
             JOIN meta.anomaly_ground_truth g
               ON g.ground_truth_id=r.ground_truth_id
             WHERE g.run_id=%s)
        """,
        (RUN_ID, RUN_ID),
    )
    assert gt_counts == (8000, 12000)

    report = evaluate_run(
        RUN_ID,
        DB,
        execution_role="reconcileiq_eval",
    )

    assert report["evaluation_boundary"] == "evaluator_only_read_only"
    assert report["event_mapping"] == {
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

    assert report["production_exception_coverage"] == {
        "production_exception_cases": 8000,
        "gt_mapped_exception_cases": 8000,
        "unexpected_production_exception_cases": 0,
        "unexpected_by_status": {},
    }

    assert report["evidence_coverage"] == {
        "gt_mapped_exception_cases": 8000,
        "cases_with_ai_evidence": 8000,
        "cases_missing_ai_evidence": 0,
        "coverage_rate": 1.0,
    }


def test_phase18_lineage_and_operational_cleanliness():
    parent = fetchone(
        """
        SELECT
            business_date::text,
            config_snapshot_id,
            status,
            started_at IS NOT NULL AS has_started_at
        FROM meta.pipeline_run
        WHERE run_id=%s
        """,
        (RUN_ID,),
    )

    assert parent[0] == "2024-01-01"
    assert parent[1] == 2
    assert parent[2] in {"RUNNING", "SUCCESS"}
    assert parent[3] is True

    stage_rows = fetchall(
        """
        SELECT
            stage_name,
            bool_or(status='SUCCESS') AS has_success,
            bool_and(status IN ('SUCCESS','FAILED')) AS all_terminal,
            bool_and(ended_at IS NOT NULL) AS all_ended,
            count(*) = count(DISTINCT attempt_number) AS unique_attempts,
            min(attempt_number) = 1
                AND max(attempt_number)::bigint = count(*) AS contiguous_attempts
        FROM meta.pipeline_stage_run
        WHERE run_id=%s
        GROUP BY stage_name
        ORDER BY stage_name
        """,
        (RUN_ID,),
    )

    stage_summary = {
        row[0]: row[1:]
        for row in stage_rows
    }

    assert {"dq", "reconciliation"} <= set(stage_summary)

    for stage_name in ("dq", "reconciliation"):
        assert stage_summary[stage_name] == (
            True,
            True,
            True,
            True,
            True,
        ), (stage_name, stage_summary[stage_name])

    completion_signals = fetchone(
        """
        SELECT
            (SELECT success_flag
             FROM gold.fact_pipeline_run
             WHERE run_id=%s),
            (SELECT success_flag
             FROM gold.v_bi_run_summary
             WHERE run_id=%s),
            EXISTS (
                SELECT 1
                FROM ai.evidence_bundle
                WHERE run_id=%s
            ),
            EXISTS (
                SELECT 1
                FROM recon.reconciliation_result
                WHERE run_id=%s
                  AND primary_status='MATCHED'
            )
        """,
        (RUN_ID, RUN_ID, RUN_ID, RUN_ID),
    )

    assert completion_signals == (
        True,
        True,
        True,
        True,
    )

    child_relations = (
        "silver.transaction_working",
        "silver.settlement_working",
        "meta.anomaly_ground_truth",
        "dq.data_quality_result",
        "dq.data_quality_exception",
        "dq.early_warning_result",
        "recon.reconciliation_result",
        "recon.reconciliation_exception",
        "gold.fact_transaction",
        "gold.fact_settlement",
        "gold.fact_reconciliation_case",
        "gold.fact_reconciliation_exception",
        "gold.fact_dq_result",
        "gold.fact_pipeline_run",
        "gold.fact_early_warning",
        "ai.evidence_bundle",
    )

    for relation in child_relations:
        orphan_count = fetchone(
            f"""
            SELECT count(*)
            FROM {relation} x
            LEFT JOIN meta.pipeline_run p
              ON p.run_id=x.run_id
            WHERE p.run_id IS NULL
            """
        )[0]
        assert orphan_count == 0, (relation, orphan_count)

    temp_run_relations = (
        "meta.pipeline_run",
        "meta.pipeline_stage_run",
        "silver.transaction_working",
        "silver.settlement_working",
        "meta.anomaly_ground_truth",
        "dq.data_quality_result",
        "recon.reconciliation_result",
        "gold.fact_transaction",
        "gold.fact_settlement",
        "gold.fact_reconciliation_case",
        "ai.evidence_bundle",
    )

    for relation in temp_run_relations:
        residue = fetchone(
            f"""
            SELECT count(*)
            FROM {relation}
            WHERE run_id BETWEEN 13 AND 16
            """
        )[0]
        assert residue == 0, (relation, residue)

def test_phase18_canonical_evidence_idempotency():
    from src.ai.evidence_builder import build_evidence_bundles

    integrity = fetchone(
        """
        WITH logical_keys AS (
            SELECT
                primary_status,
                transaction_id,
                settlement_id,
                count(*) AS case_count
            FROM recon.reconciliation_result
            WHERE run_id=%s
              AND primary_status<>'MATCHED'
            GROUP BY
                primary_status,
                transaction_id,
                settlement_id
        ),
        duplicate_scopes AS (
            SELECT scope_description
            FROM ai.evidence_bundle
            WHERE run_id=%s
            GROUP BY scope_description
            HAVING count(*)<>1
        )
        SELECT
            (SELECT count(*) FROM logical_keys),
            (SELECT count(*) FROM logical_keys WHERE case_count<>1),
            (SELECT max(case_count) FROM logical_keys),
            (SELECT count(*) FROM ai.evidence_bundle WHERE run_id=%s),
            (SELECT count(*) FROM duplicate_scopes),
            (
                SELECT count(*)
                FROM ai.evidence_bundle
                WHERE run_id=%s
                  AND scope_description LIKE
                      'reconciliation_exception_case:%%'
                  AND payload #>> '{scope,business_key}' IS NULL
            ),
            (
                SELECT count(*)
                FROM ai.evidence_bundle
                WHERE run_id=%s
                  AND (
                      payload #> '{scope}' ? 'reconciliation_id'
                      OR payload #> '{case}' ? 'evaluated_at'
                      OR jsonb_path_exists(
                          payload,
                          '$.exceptions[*].recon_exception_id'
                      )
                      OR jsonb_path_exists(
                          payload,
                          '$.exceptions[*].detected_at'
                      )
                      OR jsonb_path_exists(
                          payload,
                          '$.participants[*].participant_id'
                      )
                  )
            )
        """,
        (RUN_ID,) * 5,
    )

    assert integrity == (8000, 0, 1, 8013, 0, 0, 0)

    first = build_evidence_bundles(
        RUN_ID,
        DB,
        execution_role="reconcileiq_ai",
    )
    second = build_evidence_bundles(
        RUN_ID,
        DB,
        execution_role="reconcileiq_ai",
    )

    expected = {
        "candidate_bundles": 8013,
        "inserted_bundles": 0,
        "run_bundle_count": 8013,
    }
    assert first == expected
    assert second == expected

    scope_counts = fetchall(
        """
        SELECT
            CASE
                WHEN scope_description LIKE 'run_summary:%%'
                    THEN 'run_summary'
                WHEN scope_description LIKE 'dq_rule:%%'
                    THEN 'dq_rule'
                WHEN scope_description LIKE
                    'reconciliation_exception_case:%%'
                    THEN 'reconciliation_exception_case'
                ELSE 'other'
            END AS scope_type,
            count(*)
        FROM ai.evidence_bundle
        WHERE run_id=%s
        GROUP BY 1
        ORDER BY 1
        """,
        (RUN_ID,),
    )

    assert dict(scope_counts) == {
        "dq_rule": 12,
        "reconciliation_exception_case": 8000,
        "run_summary": 1,
    }
