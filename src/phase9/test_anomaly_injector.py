"""
Phase 9 Piece 3: Focused test suite.

Tests (no superfluous coverage):
1. Planner determinism
2. Planner seed variance
3. Real Scenario A injection acceptance test
4. Forced rollback proof
5. Same-run retry semantic idempotency
6. Baseline immutability (content checksum)
"""

import hashlib
import logging
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
import psycopg2
import psycopg2.extras

from .scenario_config import load_scenario
from .anomaly_injector import DeterministicPlanner, DeterministicPlan, InjectorOrchestrator

logger = logging.getLogger(__name__)


def get_test_run_id(conn) -> int:
    """Create a test pipeline_run using the actual Phase 8 schema/config snapshot."""
    cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    cursor.execute("""
        SELECT business_date, config_snapshot_id
        FROM meta.pipeline_run
        WHERE status = 'SUCCESS'
        ORDER BY run_id DESC
        LIMIT 1
    """)
    source = cursor.fetchone()
    if not source:
        raise ValueError("No successful Phase 8 pipeline_run exists to supply business_date/config_snapshot_id")

    cursor.execute("""
        INSERT INTO meta.pipeline_run (business_date, config_snapshot_id, status, started_at)
        VALUES (%s, %s, 'RUNNING', NOW())
        RETURNING run_id
    """, (source["business_date"], source["config_snapshot_id"]))
    run_id = cursor.fetchone()["run_id"]
    conn.commit()
    cursor.close()
    return run_id


def cleanup_test_run(conn: Any, run_id: int):
    """Clean up test data."""
    cursor = conn.cursor()
    cursor.execute("DELETE FROM meta.anomaly_ground_truth_ref WHERE ground_truth_id IN (SELECT ground_truth_id FROM meta.anomaly_ground_truth WHERE run_id = %s)", (run_id,))
    cursor.execute("DELETE FROM meta.anomaly_ground_truth WHERE run_id = %s", (run_id,))
    cursor.execute("DELETE FROM silver.settlement_working WHERE run_id = %s", (run_id,))
    cursor.execute("DELETE FROM silver.transaction_working WHERE run_id = %s", (run_id,))
    cursor.execute("DELETE FROM meta.pipeline_stage_run WHERE run_id = %s", (run_id,))
    cursor.execute("DELETE FROM meta.pipeline_run WHERE run_id = %s", (run_id,))
    conn.commit()
    cursor.close()


class TestSuite:
    """Focused Piece 3 tests."""
    
    def __init__(self, dbname: str, user: str):
        self.dbname = dbname
        self.user = user
        self.results = {}
    
    def run_all(self) -> dict:
        """Execute all focused tests."""
        tests = [
            ("test_planner_determinism_same_seed", self.test_planner_determinism_same_seed),
            ("test_planner_seed_variance", self.test_planner_seed_variance),
            ("test_scenario_a_acceptance", self.test_scenario_a_acceptance),
            ("test_forced_rollback", self.test_forced_rollback),
            ("test_same_run_retry_semantic", self.test_same_run_retry_semantic),
            ("test_baseline_immutability_checksum", self.test_baseline_immutability_checksum),
        ]
        
        passed = 0
        failed = 0
        
        for test_name, test_func in tests:
            try:
                logger.info(f"Running {test_name}...")
                test_func()
                self.results[test_name] = "PASS"
                logger.info(f"  ✓ PASS")
                passed += 1
            except AssertionError as exc:
                self.results[test_name] = f"FAIL: {exc}"
                logger.error(f"  ✗ FAIL: {exc}")
                failed += 1
            except Exception as exc:
                self.results[test_name] = f"ERROR: {exc}"
                logger.error(f"  ✗ ERROR: {exc}")
                failed += 1
        
        logger.info(f"\n{'='*70}")
        logger.info(f"Results: {passed}/{len(tests)} passed")
        for test_name, result in self.results.items():
            status = "✓" if result == "PASS" else "✗"
            logger.info(f"  {status} {test_name}: {result}")
        
        return self.results
    
    # ========================================================================
    # Test 1: Planner determinism (same seed → same targets)
    # ========================================================================
    
    def test_planner_determinism_same_seed(self):
        """Plan twice with same seed → identical targets (fresh connection each)."""
        scenario_cfg = load_scenario("config/scenarios/scenario_a.yaml", "config/baseline_config.yaml")
        
        run_id_1 = 999001
        run_id_2 = 999002
        
        # Fresh connection for plan A
        conn_a = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
        conn_a.set_session(readonly=True)
        planner1 = DeterministicPlanner(conn_a, scenario_cfg, run_id_1)
        plan1 = planner1.plan()
        conn_a.close()
        
        # Fresh connection for plan B
        conn_b = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
        conn_b.set_session(readonly=True)
        planner2 = DeterministicPlanner(conn_b, scenario_cfg, run_id_2)
        plan2 = planner2.plan()
        conn_b.close()
        
        # Compare targets
        targets1 = [(t.anomaly_type, t.originating_transaction_id if hasattr(t, 'originating_transaction_id') else t.case_anchor) for t in plan1.all_targets()]
        targets2 = [(t.anomaly_type, t.originating_transaction_id if hasattr(t, 'originating_transaction_id') else t.case_anchor) for t in plan2.all_targets()]
        
        assert targets1 == targets2, f"Plans differ: {len(targets1)} vs {len(targets2)} targets"
        assert len(targets1) == 8000, f"Expected 8000 targets, got {len(targets1)}"
    
    # ========================================================================
    # Test 2: Planner seed variance (different seed → different targets)
    # ========================================================================
    
    def test_planner_seed_variance(self):
        """Prove seed variance: different seeds → different targets, but deterministic within seed."""
        scenario_cfg_42 = load_scenario("config/scenarios/scenario_a.yaml", "config/baseline_config.yaml")
        assert scenario_cfg_42.data["determinism"]["effective_seed"] == 42
        
        # Create in-memory copy with different seed (seed=43)
        import copy
        scenario_cfg_43 = copy.deepcopy(scenario_cfg_42)
        scenario_cfg_43.data["determinism"]["effective_seed"] = 43
        
        # Test A: Seed 42 twice → identical targets (fresh connection each)
        # Plan 42-A
        conn_42_a = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
        conn_42_a.set_session(readonly=True)
        planner_42_a = DeterministicPlanner(conn_42_a, scenario_cfg_42, 999021)
        plan_42_a = planner_42_a.plan()
        conn_42_a.close()
        
        # Plan 42-B (fresh connection)
        conn_42_b = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
        conn_42_b.set_session(readonly=True)
        planner_42_b = DeterministicPlanner(conn_42_b, scenario_cfg_42, 999022)
        plan_42_b = planner_42_b.plan()
        conn_42_b.close()
        
        targets_42_a = [(t.anomaly_type, getattr(t, 'originating_transaction_id', None) or t.case_anchor) for t in plan_42_a.all_targets()]
        targets_42_b = [(t.anomaly_type, getattr(t, 'originating_transaction_id', None) or t.case_anchor) for t in plan_42_b.all_targets()]
        
        assert targets_42_a == targets_42_b, f"Seed 42: plans differ (determinism broken)"
        logger.info(f"✓ Seed 42: deterministic (8000 identical targets)")
        
        # Test B: Seed 43 twice → identical targets (fresh connection each)
        # Plan 43-A
        conn_43_a = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
        conn_43_a.set_session(readonly=True)
        planner_43_a = DeterministicPlanner(conn_43_a, scenario_cfg_43, 999023)
        plan_43_a = planner_43_a.plan()
        conn_43_a.close()
        
        # Plan 43-B (fresh connection)
        conn_43_b = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
        conn_43_b.set_session(readonly=True)
        planner_43_b = DeterministicPlanner(conn_43_b, scenario_cfg_43, 999024)
        plan_43_b = planner_43_b.plan()
        conn_43_b.close()
        
        targets_43_a = [(t.anomaly_type, getattr(t, 'originating_transaction_id', None) or t.case_anchor) for t in plan_43_a.all_targets()]
        targets_43_b = [(t.anomaly_type, getattr(t, 'originating_transaction_id', None) or t.case_anchor) for t in plan_43_b.all_targets()]
        
        assert targets_43_a == targets_43_b, f"Seed 43: plans differ (determinism broken)"
        logger.info(f"✓ Seed 43: deterministic (8000 identical targets)")
        
        # Test C: Seed 42 ≠ Seed 43 → different targets
        # (at least some existing-case targets should differ due to different ranking)
        assert targets_42_a != targets_43_a, f"Seed variance: seeds produce identical targets (variance broken)"
        logger.info(f"✓ Seed 42 ≠ Seed 43: variance proven (different ranking)")
        
        # Test D: Both seeds maintain counts/disjointness
        expected = {
            "DUPLICATE_TRANSACTION": 1000,
            "DUPLICATE_SETTLEMENT": 1000,
            "AMOUNT_MISMATCH": 1000,
            "LATE_SETTLEMENT": 1000,
            "SETTLEMENT_FAILED": 1000,
            "PENDING_BEYOND_SLA": 1000,
            "MISSING_SETTLEMENT": 1000,
            "INVALID_REFERENCE": 500,
            "ORPHAN_SETTLEMENT": 500,
        }
        
        for plan, seed in [(plan_42_a, 42), (plan_43_a, 43)]:
            counts = {}
            for t in plan.all_targets():
                counts[t.anomaly_type] = counts.get(t.anomaly_type, 0) + 1
            
            for atype, expected_count in expected.items():
                assert counts.get(atype, 0) == expected_count, f"Seed {seed} {atype}: {counts.get(atype, 0)} vs {expected_count}"
        
        logger.info(f"✓ Both seeds: exact counts preserved")
        
        # Test E: Disjointness and templates maintained
        for plan, seed in [(plan_42_a, 42), (plan_43_a, 43)]:
            templates = {t.template_settlement_id for t in plan.synthetic_targets}
            assert len(templates) == 1000, f"Seed {seed}: {len(templates)} unique templates vs 1000"
        
        logger.info(f"✓ Both seeds: 1000 unique templates, disjointness maintained")
    
    # ========================================================================
    # Test 3: Real Scenario A acceptance test
    # ========================================================================
    
    def test_scenario_a_acceptance(self):
        """Full Scenario A injection → verify post-injection counts, GT, baselines."""
        conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
        
        # Get real test run_id from pipeline_run (Phase 8 infrastructure)
        run_id = get_test_run_id(conn)
        logger.info(f"Using existing pipeline_run.run_id = {run_id}")
        conn.close()
        
        try:
            scenario_cfg = load_scenario("config/scenarios/scenario_a.yaml", "config/baseline_config.yaml")
            
            # Snapshot baseline counts before injection
            conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM silver.transaction_baseline")
            baseline_txn_before = cursor.fetchone()[0]
            cursor.execute("SELECT COUNT(*) FROM silver.settlement_baseline")
            baseline_stl_before = cursor.fetchone()[0]
            cursor.close()
            conn.close()
            
            # Run injection
            orchestrator = InjectorOrchestrator(self.dbname, self.user, scenario_cfg, run_id)
            result = orchestrator.inject()
            
            assert result["status"] == "success", f"Injection failed: {result}"
            
            # Verify working counts AFTER injection (post-injection state)
            # Initial: 1,029,493 total (including 223,733 CASH_IN)
            # + 1,000 DUPLICATE_TRANSACTION = 1,030,493
            assert result["working_txns"] == 1030493, f"TXN count: {result['working_txns']} vs 1030493"
            
            # Initial: 805,760
            # + 1,000 DUPLICATE_SETTLEMENT, - 1,000 MISSING_SETTLEMENT, + 500 INVALID_REFERENCE, + 500 ORPHAN_SETTLEMENT
            # = 805,760 + 1,000 - 1,000 + 500 + 500 = 806,760
            assert result["working_stls"] == 806760, f"STL count: {result['working_stls']} vs 806760"
            
            # Verify GT
            assert result["gt_events"] == 8000, f"GT events: {result['gt_events']}"
            
            # GT-refs per anomaly:
            # DUPLICATE_TRANSACTION: 1000 × 2 refs = 2,000
            # DUPLICATE_SETTLEMENT: 1000 × 2 refs = 2,000
            # AMOUNT_MISMATCH: 1000 × 1 ref = 1,000
            # LATE_SETTLEMENT: 1000 × 1 ref = 1,000
            # SETTLEMENT_FAILED: 1000 × 1 ref = 1,000
            # PENDING_BEYOND_SLA: 1000 × 1 ref = 1,000
            # MISSING_SETTLEMENT: 1000 × 2 refs = 2,000 (baseline settlement_id + working txn_row_id)
            # INVALID_REFERENCE: 500 × 2 refs = 1,000
            # ORPHAN_SETTLEMENT: 500 × 2 refs = 1,000
            # Total: 12,000 refs
            expected_refs = 2000 + 2000 + 1000 + 1000 + 1000 + 1000 + 2000 + 1000 + 1000
            assert result["gt_refs"] == expected_refs, f"GT refs: {result['gt_refs']} vs {expected_refs}"
            
            # Verify anomaly counts
            expected_counts = {
                "DUPLICATE_TRANSACTION": 1000,
                "DUPLICATE_SETTLEMENT": 1000,
                "AMOUNT_MISMATCH": 1000,
                "LATE_SETTLEMENT": 1000,
                "SETTLEMENT_FAILED": 1000,
                "PENDING_BEYOND_SLA": 1000,
                "MISSING_SETTLEMENT": 1000,
                "INVALID_REFERENCE": 500,
                "ORPHAN_SETTLEMENT": 500,
            }
            
            for atype, expected in expected_counts.items():
                actual = result["anomaly_counts"].get(atype, 0)
                assert actual == expected, f"{atype}: {actual} vs {expected}"
            
            # Verify baselines unchanged
            conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM silver.transaction_baseline")
            baseline_txn_after = cursor.fetchone()[0]
            cursor.execute("SELECT COUNT(*) FROM silver.settlement_baseline")
            baseline_stl_after = cursor.fetchone()[0]
            cursor.close()
            conn.close()
            
            assert baseline_txn_before == baseline_txn_after, "Baseline TXN changed"
            assert baseline_stl_before == baseline_stl_after, "Baseline STL changed"
            
            # Fix #9: Semantic assertions for Scenario A behavior
            self._verify_scenario_a_semantics(run_id, scenario_cfg)
            
            logger.info(f"✓ Scenario A acceptance: {result['gt_events']} GT events, {result['gt_refs']} refs")
        
        finally:
            # Cleanup
            conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
            cleanup_test_run(conn, run_id)
            conn.close()
    
    # ========================================================================
    # Test 4: Forced rollback proof
    # ========================================================================
    
    def test_forced_rollback(self):
        """Materialize + apply some anomalies, then fail before commit → verify complete rollback."""
        conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
        run_id = get_test_run_id(conn)
        conn.close()
        
        try:
            scenario_cfg = load_scenario("config/scenarios/scenario_a.yaml", "config/baseline_config.yaml")
            orchestrator = InjectorOrchestrator(self.dbname, self.user, scenario_cfg, run_id)
            
            # Use fail_after_anomaly_count to force failure AFTER materialization + some anomalies applied
            # Fail after 500 anomalies (well into anomaly application, but before commit)
            try:
                result = orchestrator.inject(fail_after_anomaly_count=500)
                assert False, "Expected RuntimeError from fail_after_anomaly_count"
            except RuntimeError as exc:
                assert "Test-induced failure after 500 anomalies" in str(exc), f"Wrong error: {exc}"
            
            # Verify complete rollback: no data should exist for this run_id
            # (transaction was rolled back before commit)
            conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
            cursor = conn.cursor()
            
            cursor.execute("SELECT COUNT(*) FROM silver.transaction_working WHERE run_id = %s", (run_id,))
            txn_count = cursor.fetchone()[0]
            
            cursor.execute("SELECT COUNT(*) FROM silver.settlement_working WHERE run_id = %s", (run_id,))
            stl_count = cursor.fetchone()[0]
            
            cursor.execute("SELECT COUNT(*) FROM meta.anomaly_ground_truth WHERE run_id = %s", (run_id,))
            gt_count = cursor.fetchone()[0]
            
            cursor.execute("SELECT COUNT(*) FROM meta.anomaly_ground_truth_ref WHERE ground_truth_id IN (SELECT ground_truth_id FROM meta.anomaly_ground_truth WHERE run_id = %s)", (run_id,))
            gt_ref_count = cursor.fetchone()[0]
            
            cursor.close()
            conn.close()
            
            # All should be 0 due to rollback
            assert txn_count == 0, f"TXN not rolled back: {txn_count} rows"
            assert stl_count == 0, f"STL not rolled back: {stl_count} rows"
            assert gt_count == 0, f"GT not rolled back: {gt_count} rows"
            assert gt_ref_count == 0, f"GT-ref not rolled back: {gt_ref_count} rows"
        
        finally:
            conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
            cleanup_test_run(conn, run_id)
            conn.close()
    
    def _logical_snapshot(self, run_id: int):
        """Return retry-stable GT + business content in one set-based query."""
        conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        cur.execute("""
            SELECT
                g.business_case_id, g.anomaly_type, g.injection_action,
                r.ref_stage, r.feed_type, r.record_ref,
                tw.transaction_id AS tw_transaction_id,
                tw.transaction_datetime AS tw_transaction_datetime,
                tw.transaction_date AS tw_transaction_date,
                tw.txn_type AS tw_txn_type,
                tw.amount AS tw_amount,
                tw.currency AS tw_currency,
                tw.name_orig AS tw_name_orig,
                tw.name_dest AS tw_name_dest,
                tw.is_merchant_dest AS tw_is_merchant_dest,
                sw.settlement_id AS sw_settlement_id,
                sw.transaction_id AS sw_transaction_id,
                sw.settlement_batch_id AS sw_settlement_batch_id,
                sw.settlement_datetime AS sw_settlement_datetime,
                sw.settlement_date AS sw_settlement_date,
                sw.original_amount AS sw_original_amount,
                sw.settled_amount AS sw_settled_amount,
                sw.settlement_status AS sw_settlement_status,
                sw.settlement_currency AS sw_settlement_currency,
                sw.processing_timestamp AS sw_processing_timestamp
            FROM meta.anomaly_ground_truth g
            JOIN meta.anomaly_ground_truth_ref r
              ON r.ground_truth_id = g.ground_truth_id
            LEFT JOIN silver.transaction_working tw
              ON r.ref_stage='working'
             AND r.feed_type='transaction'
             AND tw.txn_row_id::text = r.record_ref
             AND tw.run_id = g.run_id
            LEFT JOIN silver.settlement_working sw
              ON r.ref_stage='working'
             AND r.feed_type='settlement'
             AND sw.stl_row_id::text = r.record_ref
             AND sw.run_id = g.run_id
            WHERE g.run_id = %s
            ORDER BY g.business_case_id
        """, (run_id,))
        rows = cur.fetchall()
        cur.close()
        conn.close()

        events = {}
        for row in rows:
            key = (row['business_case_id'], row['anomaly_type'], row['injection_action'])
            refs = events.setdefault(key, [])
            if row['ref_stage'] == 'baseline':
                refs.append(('baseline', row['feed_type'], row['record_ref']))
            elif row['feed_type'] == 'transaction':
                refs.append(('working_txn', (
                    row['tw_transaction_id'], row['tw_transaction_datetime'], row['tw_transaction_date'],
                    row['tw_txn_type'], Decimal(str(row['tw_amount'])), row['tw_currency'],
                    row['tw_name_orig'], row['tw_name_dest'], row['tw_is_merchant_dest']
                )))
            else:
                refs.append(('working_stl', (
                    row['sw_settlement_id'], row['sw_transaction_id'], row['sw_settlement_batch_id'],
                    row['sw_settlement_datetime'], row['sw_settlement_date'],
                    Decimal(str(row['sw_original_amount'])), Decimal(str(row['sw_settled_amount'])),
                    row['sw_settlement_status'], row['sw_settlement_currency'], row['sw_processing_timestamp']
                )))

        return tuple(sorted((k[0], k[1], k[2], tuple(sorted(v, key=repr))) for k, v in events.items()))

    # ========================================================================
    # Test 5: Same-run retry semantic idempotency
    # ========================================================================
    
    def test_same_run_retry_semantic(self):
        """Same run_id + seed + config reproduces identical logical content."""

        def logical_signature(run_id: int):
            conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
            cur = conn.cursor()

            cur.execute("""
                WITH gt AS (
                    SELECT
                        ground_truth_id,
                        business_case_id,
                        anomaly_type,
                        injection_action
                    FROM meta.anomaly_ground_truth
                    WHERE run_id = %s
                ),
                normalized_refs AS (
                    SELECT
                        g.ground_truth_id,
                        g.business_case_id,
                        g.anomaly_type,
                        g.injection_action,
                        'B|' || r.ref_stage || '|' || r.feed_type || '|' || r.record_ref
                            AS ref_payload
                    FROM gt g
                    JOIN meta.anomaly_ground_truth_ref r
                      ON r.ground_truth_id = g.ground_truth_id
                    WHERE r.ref_stage = 'baseline'

                    UNION ALL

                    SELECT
                        g.ground_truth_id,
                        g.business_case_id,
                        g.anomaly_type,
                        g.injection_action,
                        'WT|' ||
                        ROW(
                            tw.transaction_id,
                            tw.transaction_datetime,
                            tw.transaction_date,
                            tw.txn_type,
                            tw.amount,
                            tw.currency,
                            tw.name_orig,
                            tw.name_dest,
                            tw.is_merchant_dest
                        )::text AS ref_payload
                    FROM gt g
                    JOIN meta.anomaly_ground_truth_ref r
                      ON r.ground_truth_id = g.ground_truth_id
                    JOIN silver.transaction_working tw
                      ON tw.txn_row_id::text = r.record_ref
                     AND tw.run_id = %s
                    WHERE r.ref_stage = 'working'
                      AND r.feed_type = 'transaction'

                    UNION ALL

                    SELECT
                        g.ground_truth_id,
                        g.business_case_id,
                        g.anomaly_type,
                        g.injection_action,
                        'WS|' ||
                        ROW(
                            sw.settlement_id,
                            sw.transaction_id,
                            sw.settlement_batch_id,
                            sw.settlement_datetime,
                            sw.settlement_date,
                            sw.original_amount,
                            sw.settled_amount,
                            sw.settlement_status,
                            sw.settlement_currency,
                            sw.processing_timestamp
                        )::text AS ref_payload
                    FROM gt g
                    JOIN meta.anomaly_ground_truth_ref r
                      ON r.ground_truth_id = g.ground_truth_id
                    JOIN silver.settlement_working sw
                      ON sw.stl_row_id::text = r.record_ref
                     AND sw.run_id = %s
                    WHERE r.ref_stage = 'working'
                      AND r.feed_type = 'settlement'
                ),
                event_payloads AS (
                    SELECT
                        business_case_id,
                        anomaly_type,
                        injection_action,
                        STRING_AGG(ref_payload, '||' ORDER BY ref_payload) AS refs_payload
                    FROM normalized_refs
                    GROUP BY
                        ground_truth_id,
                        business_case_id,
                        anomaly_type,
                        injection_action
                )
                SELECT
                    (SELECT COUNT(*) FROM gt) AS event_count,
                    (SELECT COUNT(*) FROM normalized_refs) AS ref_count,
                    MD5(
                        STRING_AGG(
                            business_case_id || '|' ||
                            anomaly_type || '|' ||
                            injection_action || '|' ||
                            refs_payload,
                            E'\\n'
                            ORDER BY business_case_id
                        )
                    ) AS logical_signature
                FROM event_payloads
            """, (run_id, run_id, run_id))

            row = cur.fetchone()
            cur.close()
            conn.close()
            return row

        conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
        run_id = get_test_run_id(conn)
        conn.close()

        try:
            scenario_cfg = load_scenario(
                "config/scenarios/scenario_a.yaml",
                "config/baseline_config.yaml",
            )

            logger.info("Retry test: first injection")
            first = InjectorOrchestrator(
                self.dbname, self.user, scenario_cfg, run_id
            ).inject()

            assert first["working_txns"] == 1030493
            assert first["working_stls"] == 806760
            assert first["gt_events"] == 8000
            assert first["gt_refs"] == 12000

            signature1 = logical_signature(run_id)
            assert signature1[0] == 8000, signature1
            assert signature1[1] == 12000, signature1

            logger.info(
                f"Retry test: first logical signature = {signature1[2]}"
            )

            logger.info("Retry test: same-run rebuild")
            second = InjectorOrchestrator(
                self.dbname, self.user, scenario_cfg, run_id
            ).inject()

            assert second["working_txns"] == 1030493
            assert second["working_stls"] == 806760
            assert second["gt_events"] == 8000
            assert second["gt_refs"] == 12000

            signature2 = logical_signature(run_id)
            assert signature2[0] == 8000, signature2
            assert signature2[1] == 12000, signature2

            logger.info(
                f"Retry test: second logical signature = {signature2[2]}"
            )

            assert signature1 == signature2, (
                f"Same-run logical content changed: "
                f"{signature1} != {signature2}"
            )

        finally:
            conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
            cleanup_test_run(conn, run_id)
            conn.close()

    # ========================================================================
    # Test 6: Baseline immutability (content checksum)
    # ========================================================================
    
    def _verify_scenario_a_semantics(self, run_id: int, scenario_cfg: Any) -> None:
        """Fix #2: Verify Scenario A semantic behavior using GT refs and business content."""
        conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
        cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        
        # CASH_IN: all 223,733 rows preserved exactly (check baseline match)
        cursor.execute("""
            SELECT COUNT(*) FROM silver.transaction_working tw
            WHERE run_id = %s AND txn_type = 'CASH_IN'
        """, (run_id,))
        cash_in_count = next(iter(cursor.fetchone().values()))
        assert cash_in_count == 223733, f"CASH_IN: {cash_in_count} vs 223733"
        
        # DUPLICATE_TRANSACTION: 1000 GT cases, exactly 2 physical rows each
        cursor.execute("""
            SELECT COUNT(*) FROM meta.anomaly_ground_truth
            WHERE run_id = %s AND anomaly_type = 'DUPLICATE_TRANSACTION'
        """, (run_id,))
        dup_txn_gt = next(iter(cursor.fetchone().values()))
        assert dup_txn_gt == 1000, f"DUPLICATE_TRANSACTION GT: {dup_txn_gt} vs 1000"
        
        # For each GT case, extract transaction_id from business_case_id (format: GT1|TYPE|txn_id|seed)
        cursor.execute("""
            SELECT COUNT(DISTINCT tw.transaction_id) as unique_txns, COUNT(*) as total_rows
            FROM silver.transaction_working tw
            WHERE run_id = %s 
            AND transaction_id IN (
                SELECT SPLIT_PART(business_case_id, '|', 3)
                FROM meta.anomaly_ground_truth
                WHERE run_id = %s AND anomaly_type = 'DUPLICATE_TRANSACTION'
            )
        """, (run_id, run_id))
        row = cursor.fetchone()
        assert row['unique_txns'] == 1000, f"DUP_TXN unique txn_ids: {row['unique_txns']} vs 1000"
        assert row['total_rows'] == 2000, f"DUP_TXN total rows: {row['total_rows']} vs 2000"
        
        # DUPLICATE_SETTLEMENT: 1000 GT cases, exactly 2 physical rows each
        cursor.execute("""
            SELECT COUNT(*) FROM meta.anomaly_ground_truth
            WHERE run_id = %s AND anomaly_type = 'DUPLICATE_SETTLEMENT'
        """, (run_id,))
        dup_stl_gt = next(iter(cursor.fetchone().values()))
        assert dup_stl_gt == 1000, f"DUPLICATE_SETTLEMENT GT: {dup_stl_gt} vs 1000"
        
        # Extract transaction_id from business_case_id, count working settlements
        cursor.execute("""
            SELECT COUNT(DISTINCT sw.transaction_id) as unique_txns, COUNT(*) as total_rows
            FROM silver.settlement_working sw
            WHERE run_id = %s 
            AND transaction_id IN (
                SELECT SPLIT_PART(business_case_id, '|', 3)
                FROM meta.anomaly_ground_truth
                WHERE run_id = %s AND anomaly_type = 'DUPLICATE_SETTLEMENT'
            )
        """, (run_id, run_id))
        row = cursor.fetchone()
        assert row['unique_txns'] == 1000, f"DUP_STL unique txn_ids: {row['unique_txns']} vs 1000"
        assert row['total_rows'] == 2000, f"DUP_STL total rows: {row['total_rows']} vs 2000"
        
        # AMOUNT_MISMATCH: 1000, abs(settled_amount - original_amount) exceeds tolerance
        tolerance = Decimal(str(scenario_cfg.data["reconciliation_assumptions"]["amount_tolerance_assumed"]))
        cursor.execute("""
            SELECT COUNT(*) FROM silver.settlement_working sw
            WHERE run_id = %s 
            AND transaction_id IN (
                SELECT SPLIT_PART(business_case_id, '|', 3)
                FROM meta.anomaly_ground_truth
                WHERE run_id = %s AND anomaly_type = 'AMOUNT_MISMATCH'
            )
            AND ABS(settled_amount - original_amount) >= %s
        """, (run_id, run_id, tolerance))
        amount_mismatch_count = next(iter(cursor.fetchone().values()))
        assert amount_mismatch_count == 1000, f"AMOUNT_MISMATCH exceeding tolerance: {amount_mismatch_count} vs 1000"
        
        # MISSING_SETTLEMENT: 1000, transactions have no working settlements
        # GT-ref captures working txn_row_id (physical ID)
        cursor.execute("""
            SELECT COUNT(DISTINCT tw.txn_row_id) as txn_with_no_settlement
            FROM silver.transaction_working tw
            WHERE run_id = %s
            AND tw.txn_row_id::text IN (
                SELECT record_ref FROM meta.anomaly_ground_truth_ref
                WHERE ref_stage = 'working' AND feed_type = 'transaction'
                AND ground_truth_id IN (
                    SELECT ground_truth_id FROM meta.anomaly_ground_truth
                    WHERE run_id = %s AND anomaly_type = 'MISSING_SETTLEMENT'
                )
            )
            AND NOT EXISTS (
                SELECT 1 FROM silver.settlement_working sw
                WHERE sw.transaction_id = tw.transaction_id AND sw.run_id = %s
            )
        """, (run_id, run_id, run_id))
        missing_settlement_count = next(iter(cursor.fetchone().values()))
        assert missing_settlement_count == 1000, f"MISSING_SETTLEMENT (no working stl): {missing_settlement_count} vs 1000"
        
        # INVALID_REFERENCE: exactly 500, configured settlement band + no matching transaction
        invalid_ref_band = scenario_cfg.data["synthetic_namespaces"]["invalid_reference_settlement_ids"]
        invalid_ref_start = invalid_ref_band.get('start', 0)
        invalid_ref_end = invalid_ref_band.get('end', invalid_ref_start + 999)
        
        cursor.execute("""
            SELECT COUNT(*) FROM silver.settlement_working sw
            WHERE run_id = %s 
            AND sw.stl_row_id::text IN (
                SELECT record_ref FROM meta.anomaly_ground_truth_ref
                WHERE ref_stage = 'working' AND feed_type = 'settlement'
                AND ground_truth_id IN (
                    SELECT ground_truth_id FROM meta.anomaly_ground_truth
                    WHERE run_id = %s AND anomaly_type = 'INVALID_REFERENCE'
                )
            )
            AND settlement_id LIKE %s
            AND CAST(SUBSTRING(settlement_id FROM LENGTH(%s) + 1) AS INTEGER) BETWEEN %s AND %s
            AND NOT EXISTS (
                SELECT 1 FROM silver.transaction_working tw
                WHERE tw.transaction_id = sw.transaction_id AND tw.run_id = %s
            )
        """, (run_id, run_id, f"{invalid_ref_band['prefix']}%", invalid_ref_band['prefix'], invalid_ref_start, invalid_ref_end, run_id))
        invalid_ref_count = next(iter(cursor.fetchone().values()))
        assert invalid_ref_count == 500, f"INVALID_REFERENCE in band: {invalid_ref_count} vs 500"
        
        # ORPHAN_SETTLEMENT: exactly 500, configured settlement/txn_ref bands + no matching transaction
        orphan_stl_band = scenario_cfg.data["synthetic_namespaces"]["orphan_settlement_ids"]
        orphan_stl_start = orphan_stl_band.get('start', 0)
        orphan_stl_end = orphan_stl_band.get('end', orphan_stl_start + 999)
        orphan_txn_band = scenario_cfg.data["synthetic_namespaces"].get("orphan_txn_refs", {})
        
        cursor.execute("""
            SELECT COUNT(*) FROM silver.settlement_working sw
            WHERE run_id = %s 
            AND sw.stl_row_id::text IN (
                SELECT record_ref FROM meta.anomaly_ground_truth_ref
                WHERE ref_stage = 'working' AND feed_type = 'settlement'
                AND ground_truth_id IN (
                    SELECT ground_truth_id FROM meta.anomaly_ground_truth
                    WHERE run_id = %s AND anomaly_type = 'ORPHAN_SETTLEMENT'
                )
            )
            AND settlement_id LIKE %s
            AND CAST(SUBSTRING(settlement_id FROM LENGTH(%s) + 1) AS INTEGER) BETWEEN %s AND %s
            AND NOT EXISTS (
                SELECT 1 FROM silver.transaction_working tw2
                WHERE tw2.transaction_id = sw.transaction_id AND tw2.run_id = %s
            )
        """, (run_id, run_id, f"{orphan_stl_band['prefix']}%", orphan_stl_band['prefix'], orphan_stl_start, orphan_stl_end, run_id))
        orphan_stl_count = next(iter(cursor.fetchone().values()))
        assert orphan_stl_count == 500, f"ORPHAN_SETTLEMENT in band: {orphan_stl_count} vs 500"
        
        # Verify 8000 unique business_case_id
        cursor.execute("""
            SELECT COUNT(DISTINCT business_case_id) FROM meta.anomaly_ground_truth
            WHERE run_id = %s
        """, (run_id,))
        unique_cases = next(iter(cursor.fetchone().values()))
        assert unique_cases == 8000, f"Unique business_case_id: {unique_cases} vs 8000"
        
        # CASH_IN: exact baseline equality on all business columns
        cursor.execute("""
            SELECT COUNT(*) FROM silver.transaction_working tw
            INNER JOIN silver.transaction_baseline tb ON (
                tw.transaction_id = tb.transaction_id 
                AND tw.transaction_datetime = tb.transaction_datetime
                AND tw.transaction_date = tb.transaction_date
                AND tw.amount = tb.amount
                AND tw.currency = tb.currency
                AND tw.txn_type = tb.txn_type
                AND tw.name_orig = tb.name_orig
                AND tw.name_dest = tb.name_dest
                AND tw.is_merchant_dest = tb.is_merchant_dest
            )
            WHERE tw.run_id = %s AND tw.txn_type = 'CASH_IN'
        """, (run_id,))
        cash_in_baseline_match = next(iter(cursor.fetchone().values()))
        assert cash_in_baseline_match == 223733, f"CASH_IN baseline equality: {cash_in_baseline_match} vs 223733"
        
        # DUPLICATE_TRANSACTION: rows identical except txn_row_id (all non-identity columns must match)
        cursor.execute("""
            SELECT transaction_id, COUNT(DISTINCT txn_row_id) as row_count,
                   COUNT(DISTINCT (
                       transaction_id, transaction_datetime, transaction_date, txn_type,
                       amount, currency, name_orig, name_dest, is_merchant_dest, run_id
                   )) as biz_distinct
            FROM silver.transaction_working
            WHERE run_id = %s AND transaction_id IN (
                SELECT SPLIT_PART(business_case_id, '|', 3)
                FROM meta.anomaly_ground_truth
                WHERE run_id = %s AND anomaly_type = 'DUPLICATE_TRANSACTION'
            )
            GROUP BY transaction_id
        """, (run_id, run_id))
        
        for row in cursor.fetchall():
            assert row['row_count'] == 2, f"DUP_TXN {row['transaction_id']}: {row['row_count']} rows vs 2"
            assert row['biz_distinct'] == 1, f"DUP_TXN {row['transaction_id']}: non-identity columns differ"
        
        # DUPLICATE_SETTLEMENT: rows identical except stl_row_id (all non-identity columns must match)
        cursor.execute("""
            SELECT transaction_id, COUNT(DISTINCT stl_row_id) as row_count,
                   COUNT(DISTINCT (
                       settlement_id, transaction_id, settlement_batch_id,
                       settlement_datetime, settlement_date,
                       original_amount, settled_amount, settlement_status,
                       settlement_currency, processing_timestamp, run_id
                   )) as biz_distinct
            FROM silver.settlement_working
            WHERE run_id = %s AND transaction_id IN (
                SELECT SPLIT_PART(business_case_id, '|', 3)
                FROM meta.anomaly_ground_truth
                WHERE run_id = %s AND anomaly_type = 'DUPLICATE_SETTLEMENT'
            )
            GROUP BY transaction_id
        """, (run_id, run_id))
        
        for row in cursor.fetchall():
            assert row['row_count'] == 2, f"DUP_STL {row['transaction_id']}: {row['row_count']} rows vs 2"
            assert row['biz_distinct'] == 1, f"DUP_STL {row['transaction_id']}: non-identity columns differ"
        
        # LATE_SETTLEMENT: within SLA + configured min/max bounds
        sla_hours = scenario_cfg.baseline_settings["settlement_sla_hours"]
        late_spec = next(s for s in scenario_cfg.data["anomalies"] if s["type"] == "LATE_SETTLEMENT")
        min_hours_past = late_spec["min_hours_past_sla"]
        max_hours_past = late_spec["max_hours_past_sla"]
        
        cursor.execute("""
            SELECT COUNT(*) FROM silver.settlement_working sw
            INNER JOIN silver.transaction_working tw ON sw.transaction_id = tw.transaction_id AND sw.run_id = tw.run_id
            WHERE sw.run_id = %s
            AND sw.transaction_id IN (
                SELECT SPLIT_PART(business_case_id, '|', 3)
                FROM meta.anomaly_ground_truth
                WHERE run_id = %s AND anomaly_type = 'LATE_SETTLEMENT'
            )
            AND EXTRACT(EPOCH FROM (sw.settlement_datetime - tw.transaction_datetime)) / 3600.0 
                BETWEEN %s AND %s
        """, (run_id, run_id, float(sla_hours + min_hours_past), float(sla_hours + max_hours_past)))
        
        late_within_bounds = next(iter(cursor.fetchone().values()))
        assert late_within_bounds == 1000, f"LATE_SETTLEMENT within SLA+bounds: {late_within_bounds} vs 1000"
        
        # SETTLEMENT_FAILED: status=FAILED, settlement_datetime=NULL, settlement_date=NULL, processing_timestamp set
        cursor.execute("""
            SELECT COUNT(*) FROM silver.settlement_working
            WHERE run_id = %s
            AND transaction_id IN (
                SELECT SPLIT_PART(business_case_id, '|', 3)
                FROM meta.anomaly_ground_truth
                WHERE run_id = %s AND anomaly_type = 'SETTLEMENT_FAILED'
            )
            AND settlement_status = 'FAILED'
            AND settlement_datetime IS NULL
            AND settlement_date IS NULL
            AND processing_timestamp IS NOT NULL
        """, (run_id, run_id))
        
        failed_semantics = next(iter(cursor.fetchone().values()))
        assert failed_semantics == 1000, f"SETTLEMENT_FAILED semantics: {failed_semantics} vs 1000"
        
        # PENDING_BEYOND_SLA: status=PENDING, settlement_datetime=NULL, processing_timestamp beyond SLA
        pending_spec = next(s for s in scenario_cfg.data["anomalies"] if s["type"] == "PENDING_BEYOND_SLA")
        pending_min = pending_spec["min_hours_past_sla"]
        pending_max = pending_spec["max_hours_past_sla"]
        
        cursor.execute("""
            SELECT COUNT(*) FROM silver.settlement_working sw
            INNER JOIN silver.transaction_working tw ON sw.transaction_id = tw.transaction_id AND sw.run_id = tw.run_id
            WHERE sw.run_id = %s
            AND sw.transaction_id IN (
                SELECT SPLIT_PART(business_case_id, '|', 3)
                FROM meta.anomaly_ground_truth
                WHERE run_id = %s AND anomaly_type = 'PENDING_BEYOND_SLA'
            )
            AND sw.settlement_status = 'PENDING'
            AND sw.settlement_datetime IS NULL
            AND sw.processing_timestamp IS NOT NULL
            AND EXTRACT(EPOCH FROM (sw.processing_timestamp - tw.transaction_datetime)) / 3600.0 
                BETWEEN %s AND %s
        """, (run_id, run_id, float(sla_hours + pending_min), float(sla_hours + pending_max)))
        
        pending_semantics = next(iter(cursor.fetchone().values()))
        assert pending_semantics == 1000, f"PENDING_BEYOND_SLA semantics: {pending_semantics} vs 1000"
        
        cursor.close()
        conn.close()
    
    def test_baseline_immutability_checksum(self):
        """Fix #4: Baseline tables unchanged (privilege assertion + checksum)."""
        conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
        
        # Fix #4: Verify privilege constraints: reconcileiq_injector has no INSERT/UPDATE/DELETE/TRUNCATE on baselines
        cursor = conn.cursor()
        cursor.execute("""
            SELECT COUNT(*) FROM information_schema.role_table_grants
            WHERE grantee = 'reconcileiq_injector'
            AND table_name IN ('transaction_baseline', 'settlement_baseline')
            AND privilege_type IN ('INSERT', 'UPDATE', 'DELETE', 'TRUNCATE')
        """)
        bad_grants = cursor.fetchone()[0]
        assert bad_grants == 0, f"Injector has forbidden baseline grants: {bad_grants}"
        
        # Snapshot baseline content (meaningful fields, not just IDs)
        cursor.execute("""
            SELECT SUM(CAST(hashtext(CAST(ROW(transaction_id, amount, currency, txn_type, transaction_datetime) AS text)) AS bigint))
            FROM silver.transaction_baseline
        """)
        txn_hash_before = cursor.fetchone()[0]
        
        cursor.execute("""
            SELECT SUM(CAST(hashtext(CAST(ROW(settlement_id, original_amount, settled_amount, settlement_status, settlement_datetime) AS text)) AS bigint))
            FROM silver.settlement_baseline
        """)
        stl_hash_before = cursor.fetchone()[0]
        
        conn.close()
        
        # Run injection
        run_id_conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
        run_id = get_test_run_id(run_id_conn)
        run_id_conn.close()
        
        try:
            scenario_cfg = load_scenario("config/scenarios/scenario_a.yaml", "config/baseline_config.yaml")
            orchestrator = InjectorOrchestrator(self.dbname, self.user, scenario_cfg, run_id)
            orchestrator.inject()
            
            # Snapshot baseline again
            conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
            cursor = conn.cursor()
            
            cursor.execute("""
                SELECT SUM(CAST(hashtext(CAST(ROW(transaction_id, amount, currency, txn_type, transaction_datetime) AS text)) AS bigint))
                FROM silver.transaction_baseline
            """)
            txn_hash_after = cursor.fetchone()[0]
            
            cursor.execute("""
                SELECT SUM(CAST(hashtext(CAST(ROW(settlement_id, original_amount, settled_amount, settlement_status, settlement_datetime) AS text)) AS bigint))
                FROM silver.settlement_baseline
            """)
            stl_hash_after = cursor.fetchone()[0]
            
            cursor.close()
            conn.close()
            
            assert txn_hash_before == txn_hash_after, "Baseline TXN content changed"
            assert stl_hash_before == stl_hash_after, "Baseline STL content changed"
        
        finally:
            conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
            cleanup_test_run(conn, run_id)
            conn.close()


def run_tests(dbname: str = "reconcileiq", user: str = "hema") -> int:
    """Run full test suite."""
    logging.basicConfig(level=logging.INFO)
    
    logger.info("Phase 9 Piece 3: Focused Test Suite")
    logger.info(f"Database: {dbname}, User: {user}\n")
    
    suite = TestSuite(dbname, user)
    results = suite.run_all()
    
    passed = sum(1 for r in results.values() if r == "PASS")
    total = len(results)
    
    if passed == total:
        logger.info("\n✓ ALL TESTS PASSED")
        return 0
    else:
        logger.error(f"\n✗ {total - passed} TESTS FAILED")
        return 1


if __name__ == "__main__":
    import sys
    sys.exit(run_tests())

# PHASE18_PYTEST_WRAPPERS
# TestSuite is also a standalone Phase 9 runner with a required constructor.
# Prevent pytest from trying to instantiate it directly; expose its six
# existing acceptance checks through normal pytest-compatible wrappers.
TestSuite.__test__ = False


def _phase9_suite():
    return TestSuite("reconcileiq", "hema")


def test_phase9_planner_determinism_same_seed():
    _phase9_suite().test_planner_determinism_same_seed()


def test_phase9_planner_seed_variance():
    _phase9_suite().test_planner_seed_variance()


def test_phase9_scenario_a_injection_acceptance():
    _phase9_suite().test_scenario_a_acceptance()


def test_phase9_forced_rollback():
    _phase9_suite().test_forced_rollback()


def test_phase9_same_run_retry_semantic():
    _phase9_suite().test_same_run_retry_semantic()


def test_phase9_baseline_immutability_checksum():
    _phase9_suite().test_baseline_immutability_checksum()
