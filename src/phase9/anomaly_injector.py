"""
Phase 9 Piece 3: Deterministic Anomaly Injection Framework (COMPLETE).

Real schema + corrected architecture:
- Preflight on separate readonly connection (orchestrator responsibility)
- Deterministic planner on readonly connection
- Mutation transaction with reconcileiq_injector role
- Real pipeline_run infrastructure (bigint run_id from Phase 8)
- Deterministic template allocation (1000 templates split across synthetic pools)
- Strict healthy template definition (scoped, SETTLED, amounts, currency, timing)
- GT refs: baseline template settlement_id + working synthetic stl_row_id (no fake txn refs)
- Same-run retry: deterministic logical content, physical IDs may differ
"""

import hashlib
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Optional
import psycopg2
import psycopg2.extras

from .scenario_config import ScenarioConfig
from .db_preflight import preflight

logger = logging.getLogger(__name__)


# ============================================================================
# Schema Constants
# ============================================================================

class WorkingSchema:
    """Real schema mapping."""
    TXN_WORKING_COLS = [
        "transaction_id", "transaction_datetime", "transaction_date",
        "txn_type", "amount", "currency", "name_orig", "name_dest", "is_merchant_dest", "run_id"
    ]
    STL_WORKING_COLS = [
        "settlement_id", "transaction_id", "settlement_batch_id",
        "settlement_datetime", "settlement_date", "original_amount", "settled_amount",
        "settlement_status", "settlement_currency", "processing_timestamp", "run_id"
    ]


# ============================================================================
# Frozen Plan Data Structures
# ============================================================================

@dataclass
class ExistingCaseTarget:
    """Existing-case anomaly target (disjoint by originating_transaction_id)."""
    anomaly_type: str
    order: int
    originating_transaction_id: str
    rank_hash: str
    
    def business_case_id(self, effective_seed: int) -> str:
        return f"GT1|{self.anomaly_type}|{self.originating_transaction_id}|{effective_seed}"


@dataclass
class SyntheticTarget:
    """Synthetic anomaly target with frozen allocated IDs."""
    anomaly_type: str
    order: int
    case_anchor: str  # Logical: INVREF-000001 or ORPHAN-000001
    synthetic_settlement_id: str  # Allocated from band
    malformed_or_orphan_ref: str  # INVREF-xxx or TXN-95xxx
    template_settlement_id: str  # Baseline template to copy from
    rank_hash: str
    
    def business_case_id(self, effective_seed: int) -> str:
        return f"GT1|{self.anomaly_type}|{self.case_anchor}|{effective_seed}"


@dataclass
class DeterministicPlan:
    """Frozen plan with all targets and allocated IDs."""
    run_id: int
    scenario_cfg: ScenarioConfig
    existing_case_targets: list[ExistingCaseTarget] = field(default_factory=list)
    synthetic_targets: list[SyntheticTarget] = field(default_factory=list)
    
    def validate(self) -> None:
        """Validate disjointness and counts."""
        claimed = set()
        for target in self.existing_case_targets:
            if target.originating_transaction_id in claimed:
                raise ValueError(f"Duplicate claim: {target.originating_transaction_id}")
            claimed.add(target.originating_transaction_id)
        
        if len(self.existing_case_targets) != 7000:
            raise ValueError(f"Expected 7000 existing-case, got {len(self.existing_case_targets)}")
        if len(self.synthetic_targets) != 1000:
            raise ValueError(f"Expected 1000 synthetic, got {len(self.synthetic_targets)}")
    
    def all_targets(self) -> list[Any]:
        """All targets sorted by order."""
        all_t = self.existing_case_targets + self.synthetic_targets
        return sorted(all_t, key=lambda t: t.order)


# ============================================================================
# Deterministic Planner
# ============================================================================

class DeterministicPlanner:
    """Plans all anomalies deterministically (readonly connection required)."""
    
    def __init__(self, conn: Any, scenario_cfg: ScenarioConfig, run_id: int):
        self.conn = conn
        self.scenario_cfg = scenario_cfg
        self.run_id = run_id
        self.effective_seed = scenario_cfg.data["determinism"]["effective_seed"]
        self._verify_readonly()
    
    def _verify_readonly(self):
        """Verify connection is readonly with proper transaction mode and role."""
        cursor = self.conn.cursor()
        
        # Configure REPEATABLE READ READ ONLY before any queries
        cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        
        # Set readonly role
        cursor.execute("SET ROLE reconcileiq_readonly")
        
        # Verify current_role
        cursor.execute("SELECT current_role")
        current_role = cursor.fetchone()[0]
        if current_role != "reconcileiq_readonly":
            cursor.close()
            raise PermissionError(f"Planner requires reconcileiq_readonly role, got {current_role}")
        
        # Verify transaction_isolation
        cursor.execute("SHOW transaction_isolation")
        isolation = cursor.fetchone()[0]
        if isolation != "repeatable read":
            cursor.close()
            raise PermissionError(f"Planner requires REPEATABLE READ, got {isolation}")
        
        # Verify transaction_read_only
        cursor.execute("SHOW transaction_read_only")
        is_readonly = cursor.fetchone()[0]
        if is_readonly != "on":
            cursor.close()
            raise PermissionError(f"Planner requires transaction_read_only=on, got {is_readonly}")
        
        cursor.close()
    
    def plan(self) -> DeterministicPlan:
        """Generate frozen anomaly plan."""
        logger.info(f"Planning Scenario A (seed={self.effective_seed})")
        
        plan = DeterministicPlan(run_id=self.run_id, scenario_cfg=self.scenario_cfg)
        
        # Read pristine baselines
        pristine = self._read_pristine_baselines()
        
        # Plan existing-case pools with shared claimed txn IDs (disjointness guarantee)
        claimed_transaction_ids = set()
        for spec in [s for s in self.scenario_cfg.data["anomalies"] if not s.get("synthetic", False)]:
            targets = self._plan_existing_case_pool(spec, pristine, claimed_transaction_ids)
            plan.existing_case_targets.extend(targets)
        
        # Assert: exactly 7000 unique originating transaction IDs claimed
        assert len(claimed_transaction_ids) == 7000, f"Expected 7000 unique txn IDs, got {len(claimed_transaction_ids)}"
        
        # Plan synthetic pools with shared template tracking (disjointness guarantee)
        claimed_templates = set()
        for spec in [s for s in self.scenario_cfg.data["anomalies"] if s.get("synthetic", False)]:
            targets = self._plan_synthetic_pool(spec, pristine, claimed_templates)
            plan.synthetic_targets.extend(targets)
        
        # Assert: all synthetic targets use distinct templates
        template_ids = [t.template_settlement_id for t in plan.synthetic_targets]
        assert len(template_ids) == len(set(template_ids)), f"Template reuse detected: {len(template_ids)} vs {len(set(template_ids))} unique"
        
        plan.validate()
        logger.info(f"✓ Plan frozen: {len(plan.existing_case_targets)} existing-case (7000 unique txn IDs), {len(plan.synthetic_targets)} synthetic, {len(claimed_templates)} unique templates")
        return plan
    
    def _read_pristine_baselines(self) -> dict[str, Any]:
        """Read immutable baselines scoped to Scenario A."""
        scope_start = self.scenario_cfg.scope_start
        scope_end = self.scenario_cfg.scope_end
        eligible_types = self.scenario_cfg.baseline_settings["eligible_transaction_types"]
        settlement_currency = self.scenario_cfg.baseline_settings["settlement_currency"]
        settlement_sla = self.scenario_cfg.baseline_settings["settlement_sla_hours"]
        tolerance = Decimal(str(self.scenario_cfg.data["reconciliation_assumptions"]["amount_tolerance_assumed"]))
        
        cursor = self.conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        
        # Eligible transactions
        cursor.execute("""
            SELECT transaction_id, transaction_datetime, amount
            FROM silver.transaction_baseline
            WHERE transaction_date >= %s AND transaction_date <= %s AND txn_type = ANY(%s)
            ORDER BY transaction_id
        """, (scope_start, scope_end, eligible_types))
        
        eligible_txns = {row["transaction_id"]: dict(row) for row in cursor.fetchall()}
        
        # Health template selector: scoped eligible, exactly 1 settlement, SETTLED, amounts match, currency, timing
        # Enforce: original_amount ≈ settled_amount AND original_amount ≈ txn_amount (within tolerance)
        cursor.execute("""
            SELECT sb.settlement_id, sb.transaction_id, sb.original_amount, sb.settled_amount,
                   sb.settlement_datetime, sb.settlement_date, sb.settlement_batch_id,
                   sb.settlement_currency, sb.processing_timestamp,
                   tw.transaction_datetime, tw.amount as txn_amount
            FROM silver.settlement_baseline sb
            INNER JOIN silver.transaction_baseline tw ON sb.transaction_id = tw.transaction_id
            WHERE tw.transaction_date >= %s AND tw.transaction_date <= %s
            AND tw.txn_type = ANY(%s)
            AND sb.settlement_status = 'SETTLED'
            AND sb.original_amount > 0
            AND sb.settled_amount > 0
            AND tw.amount > 0
            AND sb.settlement_currency = %s
            AND sb.settlement_batch_id IS NOT NULL
            AND sb.settlement_datetime IS NOT NULL
            AND sb.processing_timestamp IS NOT NULL
            AND ABS(sb.original_amount - sb.settled_amount) < %s
            AND ABS(sb.original_amount - tw.amount) < %s
            AND EXTRACT(EPOCH FROM (sb.settlement_datetime - tw.transaction_datetime)) / 3600.0 <= %s
            ORDER BY sb.settlement_id
        """, (scope_start, scope_end, eligible_types, settlement_currency, tolerance, tolerance, settlement_sla))
        
        healthy_templates = []
        template_by_txn = {}
        
        for row in cursor.fetchall():
            row_dict = dict(row)
            healthy_templates.append(row_dict)
            txn_id = row_dict["transaction_id"]
            
            if txn_id not in template_by_txn:
                template_by_txn[txn_id] = []
            template_by_txn[txn_id].append(row_dict)
        
        # Candidates: txns with exactly 1 healthy settlement
        candidates = [txn_id for txn_id in eligible_txns.keys() if txn_id in template_by_txn and len(template_by_txn[txn_id]) == 1]
        
        cursor.close()
        
        return {
            "eligible_txns": eligible_txns,
            "templates_by_txn": template_by_txn,
            "all_healthy_templates": healthy_templates,
            "candidates": candidates,
        }
    
    def _plan_existing_case_pool(self, spec: dict, pristine: dict, claimed_transaction_ids: set) -> list[ExistingCaseTarget]:
        """Plan one existing-case pool, excluding already-claimed txn IDs."""
        anomaly_type = spec["type"]
        order = spec["order"]
        count = spec["count"]
        
        candidates = pristine["candidates"]
        # Exclude already claimed transaction IDs
        available_candidates = [txn_id for txn_id in candidates if txn_id not in claimed_transaction_ids]
        
        if len(available_candidates) < count:
            raise ValueError(f"{anomaly_type}: {len(available_candidates)} available candidates < {count} needed (after exclusion)")
        
        ranked = self._rank_deterministic(available_candidates, anomaly_type)
        selected = ranked[:count]
        
        targets = []
        for txn_id in selected:
            # Add to claimed set
            claimed_transaction_ids.add(txn_id)
            
            target = ExistingCaseTarget(
                anomaly_type=anomaly_type,
                order=order,
                originating_transaction_id=txn_id,
                rank_hash=self._hash_key(txn_id, anomaly_type)
            )
            targets.append(target)
        
        return targets
    
    def _plan_synthetic_pool(self, spec: dict, pristine: dict, claimed_templates: set) -> list[SyntheticTarget]:
        """Plan synthetic pool with distinct template allocation (no reuse across pools)."""
        anomaly_type = spec["type"]
        order = spec["order"]
        count = spec["count"]
        
        healthy = pristine["all_healthy_templates"]
        if len(healthy) < 1000:
            raise ValueError(f"Only {len(healthy)} healthy templates, need 1000 for 2 synthetic pools")
        
        # Fix #7: Rank by settlement_id (stable identifier), not ordinal index
        # Create (index, settlement_id) pairs for ranking
        template_pairs = [(i, tmpl["settlement_id"]) for i, tmpl in enumerate(healthy)]
        
        # Rank pairs by settlement_id hash (deterministic)
        ranked_pairs = sorted(
            template_pairs,
            key=lambda pair: self._hash_key(pair[1], "SYNTHETIC_TEMPLATE_POOL")
        )
        ranked_indices = [pair[0] for pair in ranked_pairs]
        
        # Allocate distinct slices for each pool
        # INVALID_REFERENCE gets first 500, ORPHAN_SETTLEMENT gets next 500
        if anomaly_type == "INVALID_REFERENCE":
            pool_indices = ranked_indices[0:500]
        else:  # ORPHAN_SETTLEMENT
            pool_indices = ranked_indices[500:1000]
        
        # Verify disjointness: no template claimed twice
        for idx in pool_indices:
            template_id = healthy[idx]["settlement_id"]
            if template_id in claimed_templates:
                raise ValueError(f"Template {template_id} claimed twice (disjointness violation)")
            claimed_templates.add(template_id)
        
        # Get band config
        if anomaly_type == "INVALID_REFERENCE":
            stl_band = self.scenario_cfg.data["synthetic_namespaces"]["invalid_reference_settlement_ids"]
            ref_band = self.scenario_cfg.data["synthetic_namespaces"]["invalid_reference_malformed_refs"]
        else:
            stl_band = self.scenario_cfg.data["synthetic_namespaces"]["orphan_settlement_ids"]
            ref_band = self.scenario_cfg.data["synthetic_namespaces"]["orphan_txn_refs"]
            anchor_band = self.scenario_cfg.data["synthetic_namespaces"]["orphan_logical_anchors"]
        
        targets = []
        for i, template_idx in enumerate(pool_indices):
            template = healthy[template_idx]
            
            # Allocate unique synthetic ID from band
            synthetic_stl_id = f"{stl_band['prefix']}{stl_band['start'] + i:08d}"
            
            if anomaly_type == "INVALID_REFERENCE":
                case_anchor = ref_band["format"] % (ref_band["start"] + i)
                malformed_ref = case_anchor
            else:
                case_anchor = anchor_band["format"] % (anchor_band["start"] + i)
                # Map to TXN ref in orphan band
                malformed_ref = f"{ref_band['prefix']}{ref_band['start'] + i:08d}"
            
            target = SyntheticTarget(
                anomaly_type=anomaly_type,
                order=order,
                case_anchor=case_anchor,
                synthetic_settlement_id=synthetic_stl_id,
                malformed_or_orphan_ref=malformed_ref,
                template_settlement_id=template["settlement_id"],
                rank_hash=self._hash_key(str(template_idx), anomaly_type)
            )
            targets.append(target)
        
        return targets
    
    def _rank_deterministic(self, items: list, anomaly_type: str) -> list:
        """Sort deterministically by hash."""
        hashes = [(self._hash_key(str(item), anomaly_type), item) for item in items]
        hashes.sort()
        return [item for _, item in hashes]
    
    def _hash_key(self, stable_id: str, anomaly_type: str) -> str:
        """Hash for deterministic ranking."""
        key = f"{stable_id}:{anomaly_type}:{self.effective_seed}"
        return hashlib.md5(key.encode()).hexdigest()


# ============================================================================
# Working Feed Materialization & Application
# ============================================================================

class WorkingFeedMaterializer:
    """Materializes working feeds (requires injector role)."""
    
    def __init__(self, conn: Any, scenario_cfg: ScenarioConfig, run_id: int):
        self.conn = conn
        self.scenario_cfg = scenario_cfg
        self.run_id = run_id
    
    def materialize(self) -> None:
        """Materialize working feeds."""
        logger.info(f"Materializing working feeds for run_id={self.run_id}")
        
        # Same-run cleanup
        self._delete_existing_run()
        
        scope_start = self.scenario_cfg.scope_start
        scope_end = self.scenario_cfg.scope_end
        eligible_types = self.scenario_cfg.baseline_settings["eligible_transaction_types"]
        
        cursor = self.conn.cursor()
        
        # Eligible transactions (explicitly list baseline columns + run_id)
        txn_baseline_cols = [c for c in WorkingSchema.TXN_WORKING_COLS if c != "run_id"]
        cursor.execute(f"""
            INSERT INTO silver.transaction_working ({', '.join(WorkingSchema.TXN_WORKING_COLS)})
            SELECT {', '.join(txn_baseline_cols)}, %s AS run_id
            FROM silver.transaction_baseline
            WHERE transaction_date >= %s AND transaction_date <= %s AND txn_type = ANY(%s)
        """, (self.run_id, scope_start, scope_end, eligible_types))
        
        # CASH_IN (must remain)
        cursor.execute(f"""
            INSERT INTO silver.transaction_working ({', '.join(WorkingSchema.TXN_WORKING_COLS)})
            SELECT {', '.join(txn_baseline_cols)}, %s AS run_id
            FROM silver.transaction_baseline
            WHERE transaction_date >= %s AND transaction_date <= %s AND txn_type = 'CASH_IN'
        """, (self.run_id, scope_start, scope_end))
        
        # Settlements (explicitly list baseline columns + run_id)
        stl_baseline_cols = [c for c in WorkingSchema.STL_WORKING_COLS if c != "run_id"]
        cursor.execute(f"""
            INSERT INTO silver.settlement_working ({', '.join(WorkingSchema.STL_WORKING_COLS)})
            SELECT {', '.join(stl_baseline_cols)}, %s AS run_id
            FROM silver.settlement_baseline sb
            WHERE sb.transaction_id IN (
                SELECT transaction_id FROM silver.transaction_baseline
                WHERE transaction_date >= %s AND transaction_date <= %s AND txn_type = ANY(%s)
            )
        """, (self.run_id, scope_start, scope_end, eligible_types))
        
        cursor.close()
        logger.info(f"✓ Materialized working feeds")
    
    def _delete_existing_run(self):
        """Delete existing run data (same-run retry atomicity)."""
        cursor = self.conn.cursor()
        
        # Ground truth remains unreadable to reconcileiq_injector by design.
        # Same-run GT cleanup is performed through a narrowly-scoped SECURITY DEFINER helper.
        cursor.execute("SELECT meta.cleanup_anomaly_ground_truth_run(%s)", (self.run_id,))

        cursor.execute("DELETE FROM silver.settlement_working WHERE run_id = %s", (self.run_id,))
        cursor.execute("DELETE FROM silver.transaction_working WHERE run_id = %s", (self.run_id,))
        
        cursor.close()


class AnomalyApplier:
    """Applies all anomalies (requires injector role)."""
    
    def __init__(self, conn: Any, scenario_cfg: ScenarioConfig, run_id: int, plan: DeterministicPlan):
        self.conn = conn
        self.scenario_cfg = scenario_cfg
        self.run_id = run_id
        self.plan = plan
    
    def apply_all(self, fail_after_count: Optional[int] = None) -> dict[str, list[dict]]:
        """Apply all anomalies. Returns applied evidence for GT.
        
        Args:
            fail_after_count: if set, raise after applying this many anomalies (for testing rollback)
        """
        logger.info("Applying anomalies")
        
        applied = {}
        applied_count = 0
        
        # Apply in order
        for target in self.plan.all_targets():
            evidence = self._apply_target(target)
            
            if target.anomaly_type not in applied:
                applied[target.anomaly_type] = []
            applied[target.anomaly_type].append(evidence)
            applied_count += 1
            
            # Test hook: fail after N anomalies
            if fail_after_count is not None and applied_count >= fail_after_count:
                raise RuntimeError(f"Test-induced failure after {applied_count} anomalies (fail_after_count={fail_after_count})")
        
        logger.info(f"✓ Applied {sum(len(v) for v in applied.values())} anomalies")
        return applied
    
    def _apply_target(self, target: Any) -> dict:
        """Apply one anomaly target."""
        if isinstance(target, ExistingCaseTarget):
            return self._apply_existing_case(target)
        else:
            return self._apply_synthetic(target)
    
    def _apply_existing_case(self, target: ExistingCaseTarget) -> dict:
        """Apply existing-case anomaly."""
        anomaly_type = target.anomaly_type
        txn_id = target.originating_transaction_id
        
        cursor = self.conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        
        if anomaly_type == "DUPLICATE_TRANSACTION":
            return self._apply_duplicate_transaction(cursor, txn_id)
        elif anomaly_type == "DUPLICATE_SETTLEMENT":
            return self._apply_duplicate_settlement(cursor, txn_id)
        elif anomaly_type == "AMOUNT_MISMATCH":
            return self._apply_amount_mismatch(cursor, txn_id)
        elif anomaly_type == "LATE_SETTLEMENT":
            return self._apply_late_settlement(cursor, txn_id)
        elif anomaly_type == "SETTLEMENT_FAILED":
            return self._apply_settlement_failed(cursor, txn_id)
        elif anomaly_type == "PENDING_BEYOND_SLA":
            return self._apply_pending_beyond_sla(cursor, txn_id)
        elif anomaly_type == "MISSING_SETTLEMENT":
            return self._apply_missing_settlement(cursor, txn_id)
        else:
            raise ValueError(f"Unknown existing-case: {anomaly_type}")
    
    def _apply_duplicate_transaction(self, cursor: Any, txn_id: str) -> dict:
        """Insert duplicate txn (explicit column list to generate new txn_row_id)."""
        cursor.execute("""
            SELECT txn_row_id FROM silver.transaction_working
            WHERE transaction_id = %s AND run_id = %s
        """, (txn_id, self.run_id))
        
        orig_row_id = cursor.fetchone()["txn_row_id"]
        
        # Explicit column list: all non-identity columns
        non_identity_cols = [c for c in WorkingSchema.TXN_WORKING_COLS if c != "txn_row_id"]
        cursor.execute(f"""
            INSERT INTO silver.transaction_working ({', '.join(non_identity_cols)})
            SELECT {', '.join(non_identity_cols)} FROM silver.transaction_working
            WHERE txn_row_id = %s
            RETURNING txn_row_id
        """, (orig_row_id,))
        
        dup_row_id = cursor.fetchone()["txn_row_id"]
        cursor.close()
        
        return {
            "anomaly_type": "DUPLICATE_TRANSACTION",
            "action": "DUPLICATE",
            "originating_txn_id": txn_id,
            "original_txn_row_id": str(orig_row_id),
            "duplicate_txn_row_id": str(dup_row_id),
        }
    
    def _apply_duplicate_settlement(self, cursor: Any, txn_id: str) -> dict:
        """Insert duplicate settlement (explicit column list to generate new stl_row_id)."""
        cursor.execute("""
            SELECT stl_row_id FROM silver.settlement_working
            WHERE transaction_id = %s AND run_id = %s LIMIT 1
        """, (txn_id, self.run_id))
        
        orig_row_id = cursor.fetchone()["stl_row_id"]
        
        # Explicit column list: all non-identity columns
        non_identity_cols = [c for c in WorkingSchema.STL_WORKING_COLS if c != "stl_row_id"]
        cursor.execute(f"""
            INSERT INTO silver.settlement_working ({', '.join(non_identity_cols)})
            SELECT {', '.join(non_identity_cols)} FROM silver.settlement_working
            WHERE stl_row_id = %s
            RETURNING stl_row_id
        """, (orig_row_id,))
        
        dup_row_id = cursor.fetchone()["stl_row_id"]
        cursor.close()
        
        return {
            "anomaly_type": "DUPLICATE_SETTLEMENT",
            "action": "DUPLICATE",
            "originating_txn_id": txn_id,
            "original_stl_row_id": str(orig_row_id),
            "duplicate_stl_row_id": str(dup_row_id),
        }
    
    def _apply_amount_mismatch(self, cursor: Any, txn_id: str) -> dict:
        """Modify settled_amount."""
        spec = next(s for s in self.scenario_cfg.data["anomalies"] if s["type"] == "AMOUNT_MISMATCH")
        
        cursor.execute("""
            SELECT stl_row_id, original_amount, settled_amount FROM silver.settlement_working
            WHERE transaction_id = %s AND run_id = %s LIMIT 1
        """, (txn_id, self.run_id))
        
        row = cursor.fetchone()
        
        original = Decimal(str(row["original_amount"]))
        perturbation = Decimal(str(spec["perturbation_pct"]))
        min_delta = Decimal(str(spec["min_abs_delta"]))
        
        delta = max(perturbation * original, min_delta)
        new_settled = original + delta
        
        cursor.execute("""
            UPDATE silver.settlement_working
            SET settled_amount = %s
            WHERE stl_row_id = %s
        """, (new_settled, row["stl_row_id"]))
        
        cursor.close()
        
        return {
            "anomaly_type": "AMOUNT_MISMATCH",
            "action": "MODIFY",
            "originating_txn_id": txn_id,
            "stl_row_id": str(row["stl_row_id"]),
        }
    
    def _apply_late_settlement(self, cursor: Any, txn_id: str) -> dict:
        """Push settlement past SLA."""
        spec = next(s for s in self.scenario_cfg.data["anomalies"] if s["type"] == "LATE_SETTLEMENT")
        sla = self.scenario_cfg.baseline_settings["settlement_sla_hours"]
        
        # Fix #6: Run isolation - filter both sides by run_id
        cursor.execute("""
            SELECT sw.stl_row_id, tw.transaction_datetime
            FROM silver.settlement_working sw
            INNER JOIN silver.transaction_working tw ON sw.transaction_id = tw.transaction_id AND sw.run_id = tw.run_id
            WHERE sw.transaction_id = %s AND sw.run_id = %s AND tw.run_id = %s LIMIT 1
        """, (txn_id, self.run_id, self.run_id))
        
        row = cursor.fetchone()
        
        # Deterministic offset
        min_hours = spec["min_hours_past_sla"]
        max_hours = spec["max_hours_past_sla"]
        hash_int = int(self._hash_key(txn_id, "LATE_SETTLEMENT"), 16)
        offset = min_hours + (hash_int % (max_hours - min_hours + 1))
        
        new_dt = row["transaction_datetime"] + timedelta(hours=sla + offset)
        new_date = new_dt.date()
        
        cursor.execute("""
            UPDATE silver.settlement_working
            SET settlement_datetime = %s, settlement_date = %s, processing_timestamp = %s
            WHERE stl_row_id = %s AND run_id = %s
        """, (new_dt, new_date, new_dt, row["stl_row_id"], self.run_id))
        
        cursor.close()
        
        return {
            "anomaly_type": "LATE_SETTLEMENT",
            "action": "MODIFY",
            "originating_txn_id": txn_id,
            "stl_row_id": str(row["stl_row_id"]),
        }
    
    def _apply_settlement_failed(self, cursor: Any, txn_id: str) -> dict:
        """Mark as FAILED."""
        cursor.execute("""
            SELECT stl_row_id, settlement_datetime FROM silver.settlement_working
            WHERE transaction_id = %s AND run_id = %s LIMIT 1
        """, (txn_id, self.run_id))
        
        row = cursor.fetchone()
        
        cursor.execute("""
            UPDATE silver.settlement_working
            SET settlement_status = 'FAILED', settlement_datetime = NULL, settlement_date = NULL,
                processing_timestamp = %s
            WHERE stl_row_id = %s AND run_id = %s
        """, (row["settlement_datetime"], row["stl_row_id"], self.run_id))
        
        cursor.close()
        
        return {
            "anomaly_type": "SETTLEMENT_FAILED",
            "action": "MODIFY",
            "originating_txn_id": txn_id,
            "stl_row_id": str(row["stl_row_id"]),
        }
    
    def _apply_pending_beyond_sla(self, cursor: Any, txn_id: str) -> dict:
        """Mark as PENDING past SLA."""
        spec = next(s for s in self.scenario_cfg.data["anomalies"] if s["type"] == "PENDING_BEYOND_SLA")
        sla = self.scenario_cfg.baseline_settings["settlement_sla_hours"]
        
        # Fix #6: Run isolation - filter both sides by run_id
        cursor.execute("""
            SELECT sw.stl_row_id, tw.transaction_datetime
            FROM silver.settlement_working sw
            INNER JOIN silver.transaction_working tw ON sw.transaction_id = tw.transaction_id AND sw.run_id = tw.run_id
            WHERE sw.transaction_id = %s AND sw.run_id = %s AND tw.run_id = %s LIMIT 1
        """, (txn_id, self.run_id, self.run_id))
        
        row = cursor.fetchone()
        
        min_hours = spec["min_hours_past_sla"]
        max_hours = spec["max_hours_past_sla"]
        hash_int = int(self._hash_key(txn_id, "PENDING_BEYOND_SLA"), 16)
        offset = min_hours + (hash_int % (max_hours - min_hours + 1))
        
        processing_ts = row["transaction_datetime"] + timedelta(hours=sla + offset)
        
        cursor.execute("""
            UPDATE silver.settlement_working
            SET settlement_status = 'PENDING', settlement_datetime = NULL, settlement_date = NULL,
                processing_timestamp = %s
            WHERE stl_row_id = %s AND run_id = %s
        """, (processing_ts, row["stl_row_id"], self.run_id))
        
        cursor.close()
        
        return {
            "anomaly_type": "PENDING_BEYOND_SLA",
            "action": "MODIFY",
            "originating_txn_id": txn_id,
            "stl_row_id": str(row["stl_row_id"]),
        }
    
    def _apply_missing_settlement(self, cursor: Any, txn_id: str) -> dict:
        """Remove settlement from working."""
        cursor.execute("""
            SELECT settlement_id FROM silver.settlement_working
            WHERE transaction_id = %s AND run_id = %s LIMIT 1
        """, (txn_id, self.run_id))
        
        baseline_stl_id = cursor.fetchone()["settlement_id"]
        
        # Get working txn_row_id before deletion
        cursor.execute("""
            SELECT txn_row_id FROM silver.transaction_working
            WHERE transaction_id = %s AND run_id = %s LIMIT 1
        """, (txn_id, self.run_id))
        
        working_txn_row_id = cursor.fetchone()["txn_row_id"]
        
        cursor.execute("""
            DELETE FROM silver.settlement_working
            WHERE transaction_id = %s AND run_id = %s
        """, (txn_id, self.run_id))
        
        cursor.close()
        
        return {
            "anomaly_type": "MISSING_SETTLEMENT",
            "action": "REMOVE",
            "originating_txn_id": txn_id,
            "baseline_settlement_id": baseline_stl_id,
            "working_txn_row_id": str(working_txn_row_id),
        }
    
    def _apply_synthetic(self, target: SyntheticTarget) -> dict:
        """Insert synthetic settlement."""
        cursor = self.conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        
        # Get template
        cursor.execute("""
            SELECT original_amount, settled_amount, settlement_datetime, settlement_date,
                   settlement_batch_id, settlement_currency, processing_timestamp
            FROM silver.settlement_baseline
            WHERE settlement_id = %s
        """, (target.template_settlement_id,))
        
        template = cursor.fetchone()
        
        # Insert synthetic row with frozen IDs
        cursor.execute("""
            INSERT INTO silver.settlement_working
                (settlement_id, transaction_id, settlement_batch_id, settlement_date, settlement_datetime,
                 settlement_status, original_amount, settled_amount, settlement_currency, processing_timestamp, run_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING stl_row_id
        """, (
            target.synthetic_settlement_id,
            target.malformed_or_orphan_ref,
            template["settlement_batch_id"],
            template["settlement_date"],
            template["settlement_datetime"],
            "SETTLED",
            template["original_amount"],
            template["settled_amount"],
            template["settlement_currency"],
            template["processing_timestamp"],
            self.run_id
        ))
        
        stl_row_id = cursor.fetchone()["stl_row_id"]
        cursor.close()
        
        return {
            "anomaly_type": target.anomaly_type,
            "action": "INSERT",
            "case_anchor": target.case_anchor,
            "synthetic_stl_id": target.synthetic_settlement_id,
            "template_stl_id": target.template_settlement_id,
            "stl_row_id": str(stl_row_id),
        }
    
    def _hash_key(self, stable_id: str, anomaly_type: str) -> str:
        """Hash for offset calculation."""
        key = f"{stable_id}:{anomaly_type}:{self.plan.scenario_cfg.data['determinism']['effective_seed']}"
        return hashlib.md5(key.encode()).hexdigest()


# ============================================================================
# Ground Truth Writer
# ============================================================================

class GroundTruthWriter:
    """Writes GT main + refs tables."""
    
    def __init__(self, conn: Any, run_id: int, plan: DeterministicPlan, applied: dict):
        self.conn = conn
        self.run_id = run_id
        self.plan = plan
        self.applied = applied
        self.effective_seed = plan.scenario_cfg.data["determinism"]["effective_seed"]
    
    def write_ground_truth(self) -> tuple[int, int]:
        """Write GT records + refs. Returns (gt_count, ref_count)."""
        logger.info("Writing ground truth")
        
        cursor = self.conn.cursor()
        gt_count = 0
        ref_count = 0
        
        # Process targets in order
        applied_idx = {atype: 0 for atype in self.applied}
        
        for target in self.plan.all_targets():
            business_case_id = target.business_case_id(self.effective_seed)
            applied_list = self.applied.get(target.anomaly_type, [])
            
            if applied_idx[target.anomaly_type] >= len(applied_list):
                raise ValueError(f"Applied list exhausted for {target.anomaly_type}")
            
            evidence = applied_list[applied_idx[target.anomaly_type]]
            applied_idx[target.anomaly_type] += 1
            
            # Create GT record through narrow SECURITY DEFINER helper.
            # reconcileiq_injector remains unable to SELECT ground-truth rows.
            cursor.execute(
                "SELECT meta.insert_anomaly_ground_truth(%s, %s, %s, %s)",
                (self.run_id, target.anomaly_type, evidence["action"], business_case_id),
            )
            gt_id = cursor.fetchone()[0]
            gt_count += 1
            
            # Create refs based on anomaly type
            refs = self._build_refs(target, evidence)
            for ref_stage, feed_type, record_ref in refs:
                cursor.execute("""
                    INSERT INTO meta.anomaly_ground_truth_ref
                        (ground_truth_id, ref_stage, feed_type, record_ref)
                    VALUES (%s, %s, %s, %s)
                """, (gt_id, ref_stage, feed_type, record_ref))
                ref_count += 1
        
        cursor.close()
        
        logger.info(f"✓ Wrote {gt_count} GT events, {ref_count} refs")
        return (gt_count, ref_count)
    
    def _build_refs(self, target: Any, evidence: dict) -> list[tuple[str, str, str]]:
        """Build refs for this GT event. Returns [(ref_stage, feed_type, record_ref), ...]"""
        refs = []
        anomaly_type = target.anomaly_type
        
        if isinstance(target, ExistingCaseTarget):
            txn_id = target.originating_transaction_id
            
            if anomaly_type == "DUPLICATE_TRANSACTION":
                # Both working rows
                refs.append(("working", "transaction", evidence["original_txn_row_id"]))
                refs.append(("working", "transaction", evidence["duplicate_txn_row_id"]))
            
            elif anomaly_type == "DUPLICATE_SETTLEMENT":
                # Both working rows
                refs.append(("working", "settlement", evidence["original_stl_row_id"]))
                refs.append(("working", "settlement", evidence["duplicate_stl_row_id"]))
            
            elif anomaly_type in ["AMOUNT_MISMATCH", "LATE_SETTLEMENT", "SETTLEMENT_FAILED", "PENDING_BEYOND_SLA"]:
                # Working settlement row
                refs.append(("working", "settlement", evidence["stl_row_id"]))
            
            elif anomaly_type == "MISSING_SETTLEMENT":
                # Both: baseline settlement_id (removed) and working txn_row_id (surviving)
                refs.append(("baseline", "settlement", evidence["baseline_settlement_id"]))
                refs.append(("working", "transaction", evidence["working_txn_row_id"]))
        
        else:  # SyntheticTarget
            # Baseline template + working synthetic row (no fake txn ref)
            refs.append(("baseline", "settlement", evidence["template_stl_id"]))
            refs.append(("working", "settlement", evidence["stl_row_id"]))
        
        return refs


# ============================================================================
# Injector Orchestrator
# ============================================================================

class InjectorOrchestrator:
    """Orchestrates full injection pipeline with real pipeline infrastructure."""
    
    def __init__(self, dbname: str, user: str, scenario_cfg: ScenarioConfig, run_id: int):
        """
        Args:
            run_id: existing bigint FK to meta.pipeline_run (from Phase 8 orchestration).
                    Do not create new runs internally; use existing run_id for same-run retry.
        """
        self.dbname = dbname
        self.user = user
        self.scenario_cfg = scenario_cfg
        self.run_id = run_id
        
        if not isinstance(run_id, int) or run_id <= 0:
            raise ValueError(f"run_id must be positive integer FK to meta.pipeline_run, got {run_id}")
    
    def inject(self, fail_after_anomaly_count: Optional[int] = None) -> dict[str, Any]:
        """Execute full injection atomically."""
        try:
            # 1. Open readonly connection for preflight + planning
            ro_conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
            ro_conn.set_session(readonly=True, autocommit=False)
            
            logger.info(f"Preflight gate (Piece 2) with run_id={self.run_id}...")
            try:
                # Call Piece 2 preflight unchanged (hard gate before any mutation)
                # preflight() opens its own connection; do not pass ro_conn
                report = preflight(self.scenario_cfg, dbname=self.dbname, user=self.user)
                if not report.passed:
                    raise RuntimeError(f"Preflight failed: {report.errors}")
                logger.info(f"✓ Preflight passed")
            except Exception as exc:
                ro_conn.close()
                raise RuntimeError(f"Preflight gate blocked: {exc}")
            
            # 2. Plan on readonly connection with REPEATABLE READ mode
            logger.info(f"Planning (deterministic)...")
            ro_cursor = ro_conn.cursor()
            ro_cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            ro_cursor.close()
            
            planner = DeterministicPlanner(ro_conn, self.scenario_cfg, self.run_id)
            plan = planner.plan()
            
            ro_conn.close()
            
            # 3. Open mutation transaction
            mut_conn = psycopg2.connect(f"dbname={self.dbname} user={self.user}")
            mut_conn.set_session(autocommit=False)
            
            cursor = mut_conn.cursor()
            cursor.execute("SET ROLE reconcileiq_injector")
            cursor.close()
            
            # 4. Materialize
            materializer = WorkingFeedMaterializer(mut_conn, self.scenario_cfg, self.run_id)
            materializer.materialize()
            
            # 5. Apply
            applier = AnomalyApplier(mut_conn, self.scenario_cfg, self.run_id, plan)
            applied = applier.apply_all(fail_after_count=fail_after_anomaly_count)
            
            # 6. Write GT
            gt_writer = GroundTruthWriter(mut_conn, self.run_id, plan, applied)
            gt_count, ref_count = gt_writer.write_ground_truth()
            
            # Fix #5: Atomic verification before commit
            cursor = mut_conn.cursor()
            
            cursor.execute("SELECT COUNT(*) FROM silver.transaction_working WHERE run_id = %s", (self.run_id,))
            final_txn_count = cursor.fetchone()[0]
            
            cursor.execute("SELECT COUNT(*) FROM silver.settlement_working WHERE run_id = %s", (self.run_id,))
            final_stl_count = cursor.fetchone()[0]
            
            cursor.close()

            # Verify all counts before commit. Ground-truth tables are intentionally
            # unreadable to reconcileiq_injector, so use the exact insert counters
            # returned by GroundTruthWriter rather than weakening GT isolation.
            assert final_txn_count == 1030493, f"Pre-commit TXN count: {final_txn_count} vs 1030493"
            assert final_stl_count == 806760, f"Pre-commit STL count: {final_stl_count} vs 806760"
            assert gt_count == 8000, f"Pre-commit GT count: {gt_count} vs 8000"
            assert ref_count == 12000, f"Pre-commit GT-ref count: {ref_count} vs 12000"
            
            # 7. Commit only after all verifications pass
            mut_conn.commit()
            
            # 8. Query true POST-injection counts
            cursor = mut_conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM silver.transaction_working WHERE run_id = %s", (self.run_id,))
            final_txn_count = cursor.fetchone()[0]
            
            cursor.execute("SELECT COUNT(*) FROM silver.settlement_working WHERE run_id = %s", (self.run_id,))
            final_stl_count = cursor.fetchone()[0]
            
            cursor.close()
            mut_conn.close()
            
            logger.info(f"✓ Injection complete. Final counts: {final_txn_count} txns, {final_stl_count} stls")
            
            return {
                "run_id": self.run_id,
                "status": "success",
                "working_txns": final_txn_count,
                "working_stls": final_stl_count,
                "gt_events": gt_count,
                "gt_refs": ref_count,
                "anomaly_counts": {k: len(v) for k, v in applied.items()},
            }
        
        except Exception as exc:
            logger.error(f"✗ Injection failed: {exc}")
            try:
                mut_conn.rollback()
                mut_conn.close()
            except:
                pass
            raise
