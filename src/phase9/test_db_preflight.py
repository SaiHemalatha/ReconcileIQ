"""
Phase 9 Piece 2: Comprehensive preflight tests (revised).

Part 1: SQLite unit tests (run here, no DB needed)
Part 2: Real PostgreSQL integration test harness (run on Mac against actual reconcileiq DB)
"""

import sqlite3
import sys
import tempfile
from datetime import date, timedelta
from pathlib import Path

from .db_preflight import preflight, PreflightReport
from .scenario_config import load_scenario


def _create_test_db(db_path: str) -> sqlite3.Connection:
    """Create SQLite schema matching ReconcileIQ baseline."""
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    cursor = conn.cursor()

    cursor.execute("""
        CREATE TABLE silver_transaction_baseline (
            transaction_id TEXT PRIMARY KEY,
            transaction_date DATE,
            txn_type TEXT,
            amount DECIMAL,
            currency TEXT
        )
    """)

    cursor.execute("""
        CREATE TABLE silver_settlement_baseline (
            settlement_id TEXT PRIMARY KEY,
            transaction_id TEXT,
            settlement_date DATE,
            settlement_datetime TIMESTAMP,
            settlement_status TEXT,
            original_amount DECIMAL,
            settled_amount DECIMAL,
            settlement_currency TEXT,
            settlement_batch_id TEXT,
            processing_timestamp TIMESTAMP
        )
    """)

    conn.commit()
    return conn


def _populate_scenario_a_data(conn: sqlite3.Connection, scope_start: date, scope_end: date) -> None:
    """Populate SQLite with Scenario A populations."""
    cursor = conn.cursor()

    eligible_types = ["PAYMENT", "TRANSFER", "CASH_OUT", "DEBIT"]
    day_range = (scope_end - scope_start).days + 1

    # Eligible transactions
    for i in range(805760):
        day_offset = (i // (805760 // day_range)) % day_range
        txn_date = scope_start + timedelta(days=day_offset)
        txn_type = eligible_types[i % len(eligible_types)]
        cursor.execute(
            "INSERT INTO silver_transaction_baseline (transaction_id, transaction_date, txn_type, amount, currency) VALUES (?, ?, ?, ?, ?)",
            (f"TXN-{10000000 + i:08d}", txn_date, txn_type, 100.00, "USD"),
        )

    # CASH_IN
    for i in range(223733):
        day_offset = (i // (223733 // day_range)) % day_range
        txn_date = scope_start + timedelta(days=day_offset)
        cursor.execute(
            "INSERT INTO silver_transaction_baseline (transaction_id, transaction_date, txn_type, amount, currency) VALUES (?, ?, ?, ?, ?)",
            (f"TXN-{20000000 + i:08d}", txn_date, "CASH_IN", 50.00, "USD"),
        )

    # Settlements (exactly one per eligible)
    for i in range(805760):
        settlement_id = f"STL-{10000000 + i:08d}"
        transaction_id = f"TXN-{10000000 + i:08d}"
        day_offset = (i // (805760 // day_range)) % day_range
        settlement_date = scope_start + timedelta(days=day_offset)
        cursor.execute(
            "INSERT INTO silver_settlement_baseline (settlement_id, transaction_id, settlement_date, settlement_datetime, settlement_status, original_amount, settled_amount, settlement_currency, settlement_batch_id, processing_timestamp) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (settlement_id, transaction_id, settlement_date, f"{settlement_date}T12:00:00", "SETTLED", 100.00, 100.00, "USD", f"BATCH-{settlement_date.strftime('%Y%m%d')}", f"{settlement_date}T12:00:00"),
        )

    conn.commit()


def _patch_db_functions(conn: sqlite3.Connection) -> callable:
    """Monkey-patch db_preflight to use SQLite, return restore function."""
    from . import db_preflight

    original_query = db_preflight._query
    original_scalar = db_preflight._scalar
    original_get_conn = db_preflight._get_readonly_connection

    def sqlite_query(pg_conn, query_str, params=()):
        import re
        sql_str = query_str.replace("silver.transaction_baseline", "silver_transaction_baseline")
        sql_str = sql_str.replace("silver.settlement_baseline", "silver_settlement_baseline")
        
        # Convert = ANY(%s) to IN(...) handling lists/tuples in params
        # Count %s positions to map to params
        pct_s_positions = []
        for m in re.finditer(r'%s', sql_str):
            pct_s_positions.append(m.start())
        
        any_positions = []
        for m in re.finditer(r'(\w+)\s*=\s*ANY\(%s\)', sql_str):
            any_positions.append((m.start(), m.end(), m.group(1)))
        
        # Build final SQL and params
        final_params = []
        new_sql = sql_str
        offset = 0
        
        for any_start, any_end, col_name in sorted(any_positions, reverse=True):
            # Find which param this ANY uses based on position
            param_index = sum(1 for pos in pct_s_positions if pos < any_start)
            
            if param_index < len(params) and isinstance(params[param_index], (list, tuple)):
                # Replace = ANY(%s) with IN (?,?,...)
                placeholders = ','.join(['?' for _ in params[param_index]])
                replacement = f'{col_name} IN ({placeholders})'
                new_sql = new_sql[:any_start + offset] + replacement + new_sql[any_end + offset:]
                offset += len(replacement) - (any_end - any_start)
        
        # Build final params by expanding lists
        for param in params:
            if isinstance(param, (list, tuple)):
                final_params.extend(param)
            else:
                final_params.append(param)
        
        # Replace remaining %s with ?
        new_sql = new_sql.replace('%s', '?')
        
        cursor = conn.cursor()
        cursor.execute(new_sql, final_params)
        return [dict(row) for row in cursor.fetchall()]

    def sqlite_scalar(pg_conn, query_str, params=()):
        import re
        sql_str = query_str.replace("silver.transaction_baseline", "silver_transaction_baseline")
        sql_str = sql_str.replace("silver.settlement_baseline", "silver_settlement_baseline")
        
        # Convert = ANY(%s) to IN(...) handling lists/tuples in params
        pct_s_positions = []
        for m in re.finditer(r'%s', sql_str):
            pct_s_positions.append(m.start())
        
        any_positions = []
        for m in re.finditer(r'(\w+)\s*=\s*ANY\(%s\)', sql_str):
            any_positions.append((m.start(), m.end(), m.group(1)))
        
        # Build final SQL and params
        final_params = []
        new_sql = sql_str
        offset = 0
        
        for any_start, any_end, col_name in sorted(any_positions, reverse=True):
            # Find which param this ANY uses based on position
            param_index = sum(1 for pos in pct_s_positions if pos < any_start)
            
            if param_index < len(params) and isinstance(params[param_index], (list, tuple)):
                # Replace = ANY(%s) with IN (?,?,...)
                placeholders = ','.join(['?' for _ in params[param_index]])
                replacement = f'{col_name} IN ({placeholders})'
                new_sql = new_sql[:any_start + offset] + replacement + new_sql[any_end + offset:]
                offset += len(replacement) - (any_end - any_start)
        
        # Build final params by expanding lists
        for param in params:
            if isinstance(param, (list, tuple)):
                final_params.extend(param)
            else:
                final_params.append(param)
        
        # Replace remaining %s with ?
        new_sql = new_sql.replace('%s', '?')
        
        cursor = conn.cursor()
        cursor.execute(new_sql, final_params)
        result = cursor.fetchone()
        return result[0] if result else None

    def mock_connection(*args, **kwargs):
        return conn

    db_preflight._query = sqlite_query
    db_preflight._scalar = sqlite_scalar
    db_preflight._get_readonly_connection = mock_connection

    def restore():
        db_preflight._query = original_query
        db_preflight._scalar = original_scalar
        db_preflight._get_readonly_connection = original_get_conn

    return restore


# ============================================================================
# UNIT TESTS (SQLite)
# ============================================================================

def test_positive_scenario_a(tmpdir):
    """Positive: Scenario A with correct data."""
    print("\n=== TEST: positive_scenario_a (SQLite) ===")
    tmpdir = Path(str(tmpdir))
    db_path = str(tmpdir / "test.db")
    conn = _create_test_db(db_path)
    scope_start = date(2024, 1, 1)
    scope_end = date(2024, 1, 2)
    _populate_scenario_a_data(conn, scope_start, scope_end)
    restore = _patch_db_functions(conn)

    try:
        repo_root = Path(__file__).parent.parent.parent
        scenario_cfg = load_scenario(
            repo_root / "config/scenarios/scenario_a.yaml",
            repo_root / "config/baseline_config.yaml",
        )

        report = preflight(scenario_cfg, host="mock")
        print(f"  Passed: {report.passed}")
        for name, pop in report.populations.items():
            print(f"    {name}: {pop.actual} (expected {pop.expected}) {'✓' if pop.passed else '✗'}")
        assert report.passed, "Positive test should pass"
        print("  ✓ PASSED")
    finally:
        restore()
        conn.close()


def test_negative_duplicate_settlement(tmpdir):
    """Negative: two settlements for one eligible transaction."""
    print("\n=== TEST: negative_duplicate_settlement (SQLite) ===")
    tmpdir = Path(str(tmpdir))
    db_path = str(tmpdir / "test.db")
    conn = _create_test_db(db_path)
    scope_start = date(2024, 1, 1)
    scope_end = date(2024, 1, 2)
    _populate_scenario_a_data(conn, scope_start, scope_end)

    # Add duplicate settlement for TXN-10000000
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO silver_settlement_baseline (settlement_id, transaction_id, settlement_date, settlement_datetime, settlement_status, original_amount, settled_amount, settlement_currency, settlement_batch_id, processing_timestamp) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        ("STL-99999999", "TXN-10000000", scope_start, f"{scope_start}T12:00:00", "SETTLED", 100.00, 100.00, "USD", f"BATCH-{scope_start.strftime('%Y%m%d')}", f"{scope_start}T12:00:00"),
    )
    conn.commit()

    restore = _patch_db_functions(conn)

    try:
        repo_root = Path(__file__).parent.parent.parent
        scenario_cfg = load_scenario(
            repo_root / "config/scenarios/scenario_a.yaml",
            repo_root / "config/baseline_config.yaml",
        )

        report = preflight(scenario_cfg, host="mock")
        print(f"  Passed: {report.passed}")
        assert not report.passed, "Should fail on duplicate settlement"
        assert any("multiple" in err for err in report.errors), "Should report multiple settlement"
        print("  ✓ CORRECTLY FAILED (duplicate settlement detected)")
    finally:
        restore()
        conn.close()


def test_negative_unhealthy_template(tmpdir):
    """Negative: settlement with zero/negative amount."""
    print("\n=== TEST: negative_unhealthy_template (SQLite) ===")
    tmpdir = Path(str(tmpdir))
    db_path = str(tmpdir / "test.db")
    conn = _create_test_db(db_path)
    scope_start = date(2024, 1, 1)
    scope_end = date(2024, 1, 2)
    _populate_scenario_a_data(conn, scope_start, scope_end)

    # Mark some settlements as unhealthy (zero amount)
    cursor = conn.cursor()
    cursor.execute("UPDATE silver_settlement_baseline SET settled_amount = 0 WHERE rowid BETWEEN 1 AND 100")
    conn.commit()

    restore = _patch_db_functions(conn)

    try:
        repo_root = Path(__file__).parent.parent.parent
        scenario_cfg = load_scenario(
            repo_root / "config/scenarios/scenario_a.yaml",
            repo_root / "config/baseline_config.yaml",
        )

        report = preflight(scenario_cfg, host="mock")
        print(f"  Passed: {report.passed}")
        assert not report.passed, "Should fail on unhealthy templates"
        print("  ✓ CORRECTLY FAILED (unhealthy templates detected)")
    finally:
        restore()
        conn.close()


def test_negative_invalid_reference_collision(tmpdir):
    """Negative: transaction ID in INVREF- namespace."""
    print("\n=== TEST: negative_invalid_reference_collision (SQLite) ===")
    tmpdir = Path(str(tmpdir))
    db_path = str(tmpdir / "test.db")
    conn = _create_test_db(db_path)
    scope_start = date(2024, 1, 1)
    scope_end = date(2024, 1, 2)
    _populate_scenario_a_data(conn, scope_start, scope_end)

    # Insert a transaction in INVREF- namespace (should not exist)
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO silver_transaction_baseline (transaction_id, transaction_date, txn_type, amount, currency) VALUES (?, ?, ?, ?, ?)",
        ("INVREF-000001", scope_start, "PAYMENT", 100.00, "USD"),
    )
    conn.commit()

    restore = _patch_db_functions(conn)

    try:
        repo_root = Path(__file__).parent.parent.parent
        scenario_cfg = load_scenario(
            repo_root / "config/scenarios/scenario_a.yaml",
            repo_root / "config/baseline_config.yaml",
        )

        report = preflight(scenario_cfg, host="mock")
        print(f"  Passed: {report.passed}")
        assert not report.passed, "Should fail on INVREF collision"
        assert report.invalid_ref_status != "OK", "Should detect INVREF collision"
        print("  ✓ CORRECTLY FAILED (INVREF collision detected)")
    finally:
        restore()
        conn.close()


def run_all_unit_tests() -> int:
    """Run all SQLite unit tests."""
    import tempfile as tf
    tests = [
        test_positive_scenario_a,
        test_negative_duplicate_settlement,
        test_negative_unhealthy_template,
        test_negative_invalid_reference_collision,
    ]
    failed = []
    for test_func in tests:
        try:
            with tf.TemporaryDirectory() as tmpdir:
                test_func(tmpdir)
        except Exception as exc:
            print(f"  ✗ EXCEPTION: {exc}")
            import traceback
            traceback.print_exc()
            failed.append((test_func.__name__, exc))

    print("\n" + "=" * 70)
    print(f"SQLite Unit Tests: {len(tests) - len(failed)}/{len(tests)} passed")
    if failed:
        print("\nFailed:")
        for name, exc in failed:
            print(f"  - {name}: {exc}")
        return 1
    return 0


# ============================================================================
# REAL PostgreSQL INTEGRATION TEST (for Mac, against actual reconcileiq DB)
# ============================================================================

def integration_test_real_postgres():
    """Real PostgreSQL acceptance test (run on Mac against actual DB)."""
    print("\n" + "=" * 70)
    print("REAL PostgreSQL INTEGRATION TEST")
    print("=" * 70)

    try:
        import psycopg2
    except ImportError:
        print("ERROR: psycopg2 not installed; skipping real Postgres test")
        return 1

    dbname = "reconcileiq"
    user = "hema"
    host = "localhost"
    port = 5432

    print(f"\nConnecting to {user}@{host}:{port}/{dbname} with REPEATABLE READ READ ONLY...")

    try:
        repo_root = Path(__file__).parent.parent.parent
        scenario_cfg = load_scenario(
            repo_root / "config/scenarios/scenario_a.yaml",
            repo_root / "config/baseline_config.yaml",
        )

        from .db_preflight import preflight
        report = preflight(scenario_cfg, dbname=dbname, user=user, host=host, port=port)

    except Exception as exc:
        print(f"ERROR: {exc}")
        import traceback
        traceback.print_exc()
        return 1

    print(f"\n{report.summary()}\n")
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
            for sid in bc.sample_ids[:5]:
                print(f"      {sid}")

    return 0 if report.passed else 1


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "postgres":
        raise SystemExit(integration_test_real_postgres())
    else:
        raise SystemExit(run_all_unit_tests())
