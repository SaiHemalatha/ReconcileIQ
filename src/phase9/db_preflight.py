"""
ReconcileIQ — Phase 9 Anomaly Injection
Piece 2: Read-only database preflight guard (REVISED).

Real PostgreSQL schema contract:
  - silver.transaction_baseline: txn_type, transaction_date, amount, currency
  - silver.settlement_baseline: settlement_id, settlement_status, original_amount,
    settled_amount, settlement_date, processing_timestamp, settlement_currency
  - silver.settlement_working: stl_row_id (surrogate), transaction_id, settlement_id
  - silver.transaction_working: txn_row_id (surrogate), transaction_id, transaction_date

DB Connection:
  - psycopg2.connect("dbname=reconcileiq user=hema")
  - Transaction: REPEATABLE READ READ ONLY (explicit, verified)
  - No access to meta.anomaly_ground_truth (excluded from schema)

Scenario A Validation:
  - All transactions 2024-01-01..01-02: 1,029,493
  - Eligible (PAYMENT/TRANSFER/CASH_OUT/DEBIT): 805,760
  - CASH_IN controls: 223,733
  - Coverage: eligible + CASH_IN = all
  - Linked settlements: 805,760
  - Template pool: >= 1,000 healthy SETTLED settlements
"""

from __future__ import annotations

import sys
from dataclasses import dataclass, field
from datetime import date
from typing import Any

try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    psycopg2 = None


from .scenario_config import ScenarioConfig, ScenarioConfigError


@dataclass(frozen=True)
class PopulationCount:
    name: str
    expected: int
    actual: int

    @property
    def passed(self) -> bool:
        return self.expected == self.actual


@dataclass(frozen=True)
class BandCollision:
    band_name: str
    collision_count: int
    sample_ids: list[str]


@dataclass
class PreflightReport:
    scenario_id: str
    passed: bool
    populations: dict[str, PopulationCount]
    band_collisions: list[BandCollision]
    orphan_txn_ref_status: str
    invalid_ref_status: str
    template_pool_count: int
    template_pool_sufficient: bool
    errors: list[str] = field(default_factory=list)
    report: list[str] = field(default_factory=list)

    def summary(self) -> str:
        status = "PASS" if self.passed else "FAIL"
        return f"[{self.scenario_id}] Preflight {status}"


class PreflightError(Exception):
    pass


def _get_readonly_connection(
    dbname: str = "reconcileiq",
    user: str = "hema",
    host: str = "localhost",
    port: int = 5432,
    role: str = "reconcileiq_readonly",
) -> Any:
    """Open read-only connection as least-privilege preflight reader role.
    
    Enforces REPEATABLE READ READ ONLY and verifies:
    - Active role is reconcileiq_readonly
    - transaction_read_only is 'on'
    - transaction_isolation is 'repeatable read'
    
    Requires: preflight_reader_grants.sql has been applied to grant USAGE on silver
    and SELECT on baseline tables to reconcileiq_readonly role.
    """
    if psycopg2 is None:
        raise PreflightError("psycopg2 not installed")
    
    conn = psycopg2.connect(dbname=dbname, user=user, host=host, port=port)
    cursor = conn.cursor()
    
    # Set transaction isolation FIRST (before any query)
    cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;")
    cursor.close()
    
    # Set role to enforce least-privilege baseline read access
    cursor = conn.cursor()
    cursor.execute(f"SET ROLE {role};")
    cursor.close()
    
    # Verify all settings
    cursor = conn.cursor()
    cursor.execute(
        "SELECT current_role, current_setting('transaction_isolation'), current_setting('transaction_read_only');"
    )
    result = cursor.fetchone()
    cursor.close()
    
    if not result:
        raise PreflightError("failed to verify connection settings")
    
    active_role, isolation_level, read_only_setting = result
    
    if active_role != role:
        raise PreflightError(f"role not set; active={active_role}, expected={role}")
    
    if isolation_level.lower() != "repeatable read":
        raise PreflightError(f"isolation level incorrect; got {isolation_level}")
    
    if read_only_setting != "on":
        raise PreflightError(f"transaction_read_only not enforced; got {read_only_setting}")
    
    return conn


def _query(conn: Any, query: str, params: tuple = ()) -> list[dict[str, Any]]:
    cursor = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    try:
        cursor.execute(query, params)
        return list(cursor.fetchall())
    finally:
        cursor.close()


def _scalar(conn: Any, query: str, params: tuple = ()) -> Any:
    cursor = conn.cursor()
    try:
        cursor.execute(query, params)
        result = cursor.fetchone()
        return result[0] if result else None
    finally:
        cursor.close()


def _v_scenario_a_populations(
    conn: Any, scope_start: date, scope_end: date, 
    eligible_types: list[str], expected_eligible: int, expected_cash_in: int, expected_all: int,
    errors: list[str], report: list[str]
) -> dict[str, PopulationCount]:
    """Validate Scenario A populations using transaction-centric cohort logic.
    
    Scope is defined by transaction_date [scope_start, scope_end].
    Settlements linked to scoped transactions are valid even if settlement_date spills outside scope.
    """
    pops: dict[str, PopulationCount] = {}
    # Pass list (not tuple) to psycopg2 for ANY() — it converts to PostgreSQL array
    eligible_type_list = list(eligible_types)

    # 1. All transactions in scope (by transaction_date)
    all_count = _scalar(
        conn,
        "SELECT COUNT(*) FROM silver.transaction_baseline WHERE transaction_date >= %s AND transaction_date <= %s",
        (scope_start, scope_end),
    ) or 0
    pops["all_transaction_rows"] = PopulationCount("all_transaction_rows", expected_all, all_count)

    # 2. Eligible transactions in scope (by transaction_date)
    eligible_count = _scalar(
        conn,
        "SELECT COUNT(*) FROM silver.transaction_baseline WHERE transaction_date >= %s AND transaction_date <= %s AND txn_type = ANY(%s)",
        (scope_start, scope_end, eligible_type_list),
    ) or 0
    pops["settlement_eligible_transactions"] = PopulationCount("settlement_eligible_transactions", expected_eligible, eligible_count)

    # 3. CASH_IN in scope (by transaction_date)
    cash_in_count = _scalar(
        conn,
        "SELECT COUNT(*) FROM silver.transaction_baseline WHERE transaction_date >= %s AND transaction_date <= %s AND txn_type = 'CASH_IN'",
        (scope_start, scope_end),
    ) or 0
    pops["cash_in_controls"] = PopulationCount("cash_in_controls", expected_cash_in, cash_in_count)

    # 4. Coverage check: all = eligible + CASH_IN
    if all_count and eligible_count and cash_in_count:
        expected_sum = eligible_count + cash_in_count
        if all_count != expected_sum:
            errors.append(f"population coverage mismatch: {eligible_count} + {cash_in_count} = {expected_sum}, but all = {all_count}")
        else:
            report.append("population coverage valid (eligible + CASH_IN = all)")

    # 5. CASH_IN control: no settlements for scoped CASH_IN transactions
    cash_in_with_settlement = _scalar(
        conn,
        "SELECT COUNT(DISTINCT st.transaction_id) FROM silver.transaction_baseline st INNER JOIN silver.settlement_baseline sb ON st.transaction_id = sb.transaction_id WHERE st.transaction_date >= %s AND st.transaction_date <= %s AND st.txn_type = 'CASH_IN'",
        (scope_start, scope_end),
    ) or 0
    if cash_in_with_settlement > 0:
        errors.append(f"CASH_IN control violation: {cash_in_with_settlement} CASH_IN transactions have settlements")
    else:
        report.append("CASH_IN control valid (no settlements for CASH_IN)")

    # 6. Settlement coverage: prove exactly one settlement per scoped eligible transaction
    coverage = _query(
        conn,
        """
        WITH eligible_txns AS (
            SELECT st.transaction_id FROM silver.transaction_baseline st
            WHERE st.transaction_date >= %s AND st.transaction_date <= %s AND st.txn_type = ANY(%s)
        ),
        settlement_counts AS (
            SELECT et.transaction_id, COUNT(sb.settlement_id) as stl_count
            FROM eligible_txns et
            LEFT JOIN silver.settlement_baseline sb ON et.transaction_id = sb.transaction_id
            GROUP BY et.transaction_id
        )
        SELECT 
            SUM(CASE WHEN stl_count = 0 THEN 1 ELSE 0 END) as missing_count,
            SUM(CASE WHEN stl_count = 1 THEN 1 ELSE 0 END) as exactly_one_count,
            SUM(CASE WHEN stl_count > 1 THEN 1 ELSE 0 END) as multiple_count,
            SUM(stl_count) as physical_linked_rows
        FROM settlement_counts
        """,
        (scope_start, scope_end, eligible_type_list),
    )
    
    if coverage:
        missing = coverage[0].get("missing_count") or 0
        exactly_one = coverage[0].get("exactly_one_count") or 0
        multiple = coverage[0].get("multiple_count") or 0
        physical_linked = coverage[0].get("physical_linked_rows") or 0
        
        if missing > 0:
            errors.append(f"settlement coverage violation: {missing} eligible transactions have no settlement")
        if multiple > 0:
            errors.append(f"settlement coverage violation: {multiple} eligible transactions have multiple settlements")
        if missing == 0 and multiple == 0:
            report.append(f"settlement coverage valid: {exactly_one} txns with 1 settlement, {physical_linked} physical settlement rows")
        
        # Linked settlements count should equal exactly_one count
        settlement_count = exactly_one
    else:
        settlement_count = 0
    
    pops["linked_baseline_settlements"] = PopulationCount("linked_baseline_settlements", expected_eligible, settlement_count)

    # 7. Settlement health: all linked settlements are SETTLED with valid amounts/currency
    unhealthy_settlements = _scalar(
        conn,
        """
        SELECT COUNT(DISTINCT sb.settlement_id)
        FROM silver.settlement_baseline sb
        WHERE sb.transaction_id IN (
            SELECT st.transaction_id FROM silver.transaction_baseline st
            WHERE st.transaction_date >= %s AND st.transaction_date <= %s AND st.txn_type = ANY(%s)
        )
        AND (sb.settlement_status != 'SETTLED' OR sb.original_amount <= 0 OR sb.settled_amount <= 0)
        """,
        (scope_start, scope_end, eligible_type_list),
    ) or 0
    if unhealthy_settlements > 0:
        errors.append(f"settlement health violation: {unhealthy_settlements} settlements are not healthy (SETTLED with positive amounts)")
    else:
        report.append("settlement health valid (all linked settlements are healthy)")

    # 8. Report counts
    for name, pop in pops.items():
        if pop.passed:
            report.append(f"population '{name}': {pop.actual} (matched {pop.expected})")
        else:
            report.append(f"population '{name}': {pop.actual} (expected {pop.expected})")

    return pops


def _v_synthetic_settlement_id_collisions(
    conn: Any, bands: dict[str, Any], errors: list[str], report: list[str]
) -> list[BandCollision]:
    collisions: list[BandCollision] = []

    for band_name in ["orphan_settlement_ids", "invalid_reference_settlement_ids"]:
        band = bands.get(band_name)
        if band is None:
            continue
        start, end = band.start, band.end

        # Count ALL collisions (no LIMIT)
        total_collision_count = _scalar(
            conn,
            "SELECT COUNT(DISTINCT settlement_id) FROM silver.settlement_baseline WHERE settlement_id BETWEEN %s AND %s",
            (f"STL-{start:08d}", f"STL-{end:08d}"),
        ) or 0
        
        if total_collision_count > 0:
            # Fetch sample of up to 5 for display
            samples = _query(
                conn,
                "SELECT DISTINCT settlement_id FROM silver.settlement_baseline WHERE settlement_id BETWEEN %s AND %s ORDER BY settlement_id LIMIT 5",
                (f"STL-{start:08d}", f"STL-{end:08d}"),
            )
            sample_ids = [row["settlement_id"] for row in samples]
            collision = BandCollision(band_name=band_name, collision_count=total_collision_count, sample_ids=sample_ids)
            collisions.append(collision)
            errors.append(f"synthetic band '{band_name}' collides with {total_collision_count} baseline settlement ID(s)")
        else:
            report.append(f"synthetic band '{band_name}': no collisions (global)")

    return collisions


def _v_orphan_txn_refs(conn: Any, bands: dict[str, Any], errors: list[str], report: list[str]) -> str:
    band = bands.get("orphan_txn_refs")
    if band is None:
        errors.append("orphan_txn_refs band not found")
        return "ERROR"

    start, end = band.start, band.end
    count = _scalar(conn, "SELECT COUNT(*) FROM silver.transaction_baseline WHERE transaction_id BETWEEN %s AND %s", (f"TXN-{start:08d}", f"TXN-{end:08d}")) or 0

    if count > 0:
        errors.append(f"orphan_txn_refs band [{start}..{end}] contains {count} baseline transaction(s)")
        return "COLLISION"
    else:
        report.append("orphan_txn_refs band: clear (global)")
        return "OK"


def _v_invalid_reference_malformed_refs(conn: Any, bands: dict[str, Any], errors: list[str], report: list[str]) -> str:
    """Verify INVREF- malformed refs do not resolve to real baseline transactions or settlements."""
    band = bands.get("invalid_reference_malformed_refs")
    if band is None:
        errors.append("invalid_reference_malformed_refs band not found")
        return "ERROR"
    
    start, end = band.start, band.end
    
    # Generate INVREF- namespace
    invref_pattern_start = f"INVREF-{start:06d}"
    invref_pattern_end = f"INVREF-{end:06d}"
    
    # Check if any INVREF- refs exist as transaction IDs
    txn_collision = _scalar(
        conn,
        "SELECT COUNT(*) FROM silver.transaction_baseline WHERE transaction_id BETWEEN %s AND %s",
        (invref_pattern_start, invref_pattern_end),
    ) or 0
    
    # Check if any INVREF- refs exist as settlement transaction_id references
    stl_collision = _scalar(
        conn,
        "SELECT COUNT(*) FROM silver.settlement_baseline WHERE transaction_id BETWEEN %s AND %s",
        (invref_pattern_start, invref_pattern_end),
    ) or 0
    
    if txn_collision > 0:
        errors.append(f"INVREF- malformed refs collide: {txn_collision} baseline transactions use INVREF- namespace")
        return "COLLISION"
    
    if stl_collision > 0:
        errors.append(f"INVREF- malformed refs collide: {stl_collision} baseline settlements reference INVREF- transaction IDs")
        return "COLLISION"
    
    report.append(f"invalid_reference_malformed_refs: clear (INVREF-{start:06d}..INVREF-{end:06d} reserved)")
    return "OK"


def _v_pristine_template_pool(
    conn: Any, scope_start: date, scope_end: date, 
    eligible_types: list[str], required_count: int, settlement_currency: str,
    errors: list[str], report: list[str]
) -> tuple[int, bool]:
    """Verify sufficient pristine healthy settlements for synthetic templates.
    
    Derives candidates from the scoped eligible transaction cohort and their linked baseline settlements.
    
    Phase 8 healthy baseline semantics:
    - settlement_status = 'SETTLED'
    - original_amount > 0 AND settled_amount > 0
    - original_amount ≈ settled_amount (within 0.01 tolerance)
    - settlement_currency = expected
    - settlement_batch_id NOT NULL (required)
    - settlement_datetime NOT NULL (required)
    - processing_timestamp NOT NULL (required)
    """
    eligible_type_list = list(eligible_types)
    
    pool_count = _scalar(
        conn,
        """
        SELECT COUNT(DISTINCT sb.settlement_id)
        FROM silver.settlement_baseline sb
        WHERE sb.transaction_id IN (
            SELECT st.transaction_id FROM silver.transaction_baseline st
            WHERE st.transaction_date >= %s AND st.transaction_date <= %s
              AND st.txn_type = ANY(%s)
        )
        AND sb.settlement_status = 'SETTLED'
        AND sb.original_amount > 0
        AND sb.settled_amount > 0
        AND sb.settlement_currency = %s
        AND sb.settlement_batch_id IS NOT NULL
        AND sb.settlement_datetime IS NOT NULL
        AND sb.processing_timestamp IS NOT NULL
        AND ABS(sb.original_amount - sb.settled_amount) < 0.01
        """,
        (scope_start, scope_end, eligible_type_list, settlement_currency),
    ) or 0

    sufficient = pool_count >= required_count
    if sufficient:
        report.append(f"pristine settlement template pool: {pool_count} available (need {required_count})")
    else:
        errors.append(f"pristine settlement template pool insufficient: {pool_count} available, need {required_count}")

    return (pool_count, sufficient)


def preflight(
    scenario_cfg: ScenarioConfig,
    dbname: str = "reconcileiq",
    user: str = "hema",
    host: str = "localhost",
    port: int = 5432,
) -> PreflightReport:
    if scenario_cfg.scenario_id != "scenario_a":
        return PreflightReport(
            scenario_id=scenario_cfg.scenario_id,
            passed=False,
            populations={},
            band_collisions=[],
            orphan_txn_ref_status="ERROR",
            invalid_ref_status="OK",
            template_pool_count=0,
            template_pool_sufficient=False,
            errors=[f"Preflight only supports scenario_a"],
        )

    errors: list[str] = []
    report: list[str] = []

    # Extract expected values strictly from scenario config (no fallbacks)
    try:
        # Scope and expected populations — STRICT (no defaults)
        expected_scope = scenario_cfg.data["scope"]
        expected_pop = expected_scope["expected_population"]
        expected_all = expected_pop["all_transaction_rows"]
        expected_eligible = expected_pop["settlement_eligible_transactions"]
        expected_cash_in = expected_pop["cash_in_controls"]
        expected_linked_settlements = expected_pop["linked_baseline_settlements"]
        
        # Baseline settings — STRICT
        eligible_types = scenario_cfg.baseline_settings["eligible_transaction_types"]
        settlement_currency = scenario_cfg.baseline_settings["settlement_currency"]
        
        # Synthetic anomaly counts — STRICT (must find ORPHAN_SETTLEMENT and INVALID_REFERENCE)
        anomalies_list = scenario_cfg.data["anomalies"]
        orphan_count = None
        invalid_ref_count = None
        for anomaly in anomalies_list:
            if anomaly["type"] == "ORPHAN_SETTLEMENT":
                orphan_count = anomaly["count"]
            elif anomaly["type"] == "INVALID_REFERENCE":
                invalid_ref_count = anomaly["count"]
        
        if orphan_count is None:
            raise KeyError("ORPHAN_SETTLEMENT anomaly not found in scenario config")
        if invalid_ref_count is None:
            raise KeyError("INVALID_REFERENCE anomaly not found in scenario config")
        
        required_template_count = orphan_count + invalid_ref_count
    except (AttributeError, KeyError, TypeError) as exc:
        raise PreflightError(f"config extraction failed (strict mode): {exc}") from exc

    try:
        conn = _get_readonly_connection(dbname, user, host, port)
    except Exception as exc:
        raise PreflightError(f"database connection failed: {exc}") from exc

    try:
        report.append(f"scenario: {scenario_cfg.scenario_id}")
        report.append(f"scope: {scenario_cfg.scope_start} .. {scenario_cfg.scope_end}")
        report.append("transaction: REPEATABLE READ READ ONLY (verified)")

        populations = _v_scenario_a_populations(
            conn, scenario_cfg.scope_start, scenario_cfg.scope_end, 
            eligible_types, expected_eligible, expected_cash_in, expected_all,
            errors, report
        )
        band_collisions = _v_synthetic_settlement_id_collisions(conn, scenario_cfg.bands, errors, report)
        orphan_status = _v_orphan_txn_refs(conn, scenario_cfg.bands, errors, report)
        invalid_ref_status = _v_invalid_reference_malformed_refs(conn, scenario_cfg.bands, errors, report)
        template_count, template_sufficient = _v_pristine_template_pool(
            conn, scenario_cfg.scope_start, scenario_cfg.scope_end,
            eligible_types, required_template_count, settlement_currency,
            errors, report
        )

    finally:
        conn.close()

    passed = (
        all(p.passed for p in populations.values())
        and not band_collisions
        and orphan_status == "OK"
        and invalid_ref_status == "OK"
        and template_sufficient
        and not errors
    )

    return PreflightReport(
        scenario_id=scenario_cfg.scenario_id,
        passed=passed,
        populations=populations,
        band_collisions=band_collisions,
        orphan_txn_ref_status=orphan_status,
        invalid_ref_status=invalid_ref_status,
        template_pool_count=template_count,
        template_pool_sufficient=template_sufficient,
        errors=errors,
        report=report,
    )


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) < 2:
        print("Usage: python -m phase9.db_preflight <scenario_path> <baseline_path> [dbname] [user] [host] [port]")
        return 1

    scenario_path = args[0]
    baseline_path = args[1]
    dbname = args[2] if len(args) > 2 else "reconcileiq"
    user = args[3] if len(args) > 3 else "hema"
    host = args[4] if len(args) > 4 else "localhost"
    port = int(args[5]) if len(args) > 5 else 5432

    try:
        from .scenario_config import load_scenario
        scenario_cfg = load_scenario(scenario_path, baseline_path)
    except ScenarioConfigError as exc:
        print(f"SCENARIO CONFIG ERROR\n")
        for err in exc.errors:
            print(f"  x {err}")
        return 1

    try:
        report = preflight(scenario_cfg, dbname, user, host, port)
    except PreflightError as exc:
        print(f"PREFLIGHT ERROR: {exc}")
        return 1

    print(f"{report.summary()}\n")
    print("Report:")
    for line in report.report:
        print(f"  - {line}")
    if report.errors:
        print("\nErrors:")
        for err in report.errors:
            print(f"  x {err}")
    if report.band_collisions:
        print("\nBand collisions:")
        for bc in report.band_collisions:
            print(f"  - {bc.band_name}: {bc.collision_count} collision(s)")
            for sid in bc.sample_ids:
                print(f"      {sid}")

    return 0 if report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
