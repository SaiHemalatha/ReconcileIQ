"""
ReconcileIQ Pipeline Orchestrator
Runs the baseline pipeline stages in order under a single execution_run_id,
logging each stage to meta.pipeline_stage_run with uniform metrics, and
finalizing meta.pipeline_run. Fail-fast: a failed stage stops the pipeline.

Locked semantics:
  - execution_run_id = the current pipeline execution (meta.pipeline_run.run_id).
    It is passed to stages ONLY as the creation-lineage stamp for new rows and
    for stage logging; it NEVER filters a stage's source population.
  - Stage metrics: rows_in = logical source population evaluated;
    rows_out = rows actually newly inserted this execution;
    rows_rejected = actual rejected/quarantined (0 where N/A).
  - A 0-row idempotent rerun is SUCCESS, not FAILED.
  - A stage whose underlying function RETURNS errors != None is a FAILURE:
    the adapter raises so the runner's exception path is the single FAILED path.
  - attempt_number is per (run_id, stage_name).
  - config_snapshot is resolved by the Phase 8 hash convention (see
    compute_config_hash) and reused when unchanged; a new config inserts a new
    snapshot. Existing immutable snapshots are never mutated.
"""

import json
import hashlib
import logging
from datetime import datetime, timezone

import yaml
import psycopg2

from src.ingestion.ingestion import load_paysim_to_bronze
from src.transformation.silver_transactions import transform_transactions_to_silver
from src.settlement.settlement_simulator import generate_baseline_settlements

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

DB = "dbname=reconcileiq user=hema"
CONFIG_PATH = "config/baseline_config.yaml"
CSV_PATH = "data/PS_20174392719_1491204439457_log.csv"
SOURCE_SYSTEM_ID = 1


# ---------------------------------------------------------------------------
# Config snapshot resolution (Phase 8 convention — verified against live data).
# ---------------------------------------------------------------------------
def compute_config_hash(parsed_config):
    """
    THE Phase 8 config-hash convention (verified to match existing snapshots):
        sha256( json.dumps(parsed_yaml) ).hexdigest()
    - hash the PARSED yaml (yaml.safe_load), NOT the raw file text
    - default json.dumps: INSERTION-ORDER preserved, NO sort_keys
    - always compute from the freshly parsed config file, NEVER from the jsonb
      payload read back from PostgreSQL (jsonb does not preserve key order).
    Key-order sensitivity is an accepted property of this convention; a future
    canonical scheme would be a deliberate, versioned change creating NEW
    snapshots, never an in-place rewrite of historical ones.
    """
    return hashlib.sha256(json.dumps(parsed_config).encode()).hexdigest()


def resolve_config_snapshot(cur, config_path):
    """
    Resolve the immutable config snapshot for the current config:
      parse YAML -> compute established hash -> reuse row if hash matches,
      else insert a new snapshot. Returns config_snapshot_id.
    """
    with open(config_path) as f:
        cfg = yaml.safe_load(f)
    cfg_hash = compute_config_hash(cfg)

    cur.execute(
        "SELECT config_snapshot_id FROM meta.config_snapshot WHERE config_hash = %s",
        (cfg_hash,),
    )
    row = cur.fetchone()
    if row:
        logger.info(f"Reusing config_snapshot_id={row[0]} (hash match)")
        return row[0]

    # Not found -> insert a new immutable snapshot with the parsed payload.
    cur.execute(
        """
        INSERT INTO meta.config_snapshot (config_version, config_hash, seed, payload)
        VALUES (%s, %s, %s, %s)
        RETURNING config_snapshot_id
        """,
        (str(cfg.get("version", "1.0")), cfg_hash, int(cfg["seed"]), json.dumps(cfg)),
    )
    new_id = cur.fetchone()[0]
    logger.info(f"Inserted new config_snapshot_id={new_id} (no hash match)")
    return new_id


# ---------------------------------------------------------------------------
# Stage adapters. Each returns the normalized contract:
#   {rows_in, rows_out, rows_rejected, errors, aux}
# If the underlying function returned errors != None, the adapter RAISES so the
# runner records FAILED via one consistent path.
# ---------------------------------------------------------------------------
def _fail_if_errors(result, stage_name):
    if result.get("errors") is not None:
        raise RuntimeError(f"{stage_name} returned errors: {result['errors']}")


def run_ingestion_stage(execution_run_id):
    """rows_in = source CSV rows read; rows_out = newly inserted Bronze rows."""
    result = load_paysim_to_bronze(
        csv_path=CSV_PATH,
        db_connection_string=DB,
        run_id=execution_run_id,          # creation-lineage stamp
        source_system_id=SOURCE_SYSTEM_ID,
    )
    _fail_if_errors(result, "ingestion")
    return {
        "rows_in": result.get("source_rows_read", 0),
        "rows_out": result.get("rows_loaded", 0),
        "rows_rejected": 0,
        "errors": None,
        "aux": {},
    }


def run_silver_txn_stage(execution_run_id):
    """rows_in = full bronze.raw_transaction population; rows_out = inserted."""
    with psycopg2.connect(DB) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM bronze.raw_transaction")
            rows_in = cur.fetchone()[0]
    result = transform_transactions_to_silver(
        db_connection_string=DB,
        config_path=CONFIG_PATH,
        execution_run_id=execution_run_id,
    )
    _fail_if_errors(result, "silver_transactions")
    return {
        "rows_in": rows_in,
        "rows_out": result.get("rows_inserted", 0),
        "rows_rejected": 0,
        "errors": None,
        "aux": {},
    }


def run_settlement_stage(execution_run_id):
    """rows_in = eligible transaction population; rows_out = settlements inserted.
    batches_inserted is auxiliary only (different grain) -> aux, NOT rows_out."""
    with open(CONFIG_PATH) as f:
        eligible = list(yaml.safe_load(f)["eligible_transaction_types"])
    with psycopg2.connect(DB) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM silver.transaction_baseline WHERE txn_type = ANY(%s)",
                (eligible,),
            )
            rows_in = cur.fetchone()[0]
    result = generate_baseline_settlements(
        db_connection_string=DB,
        config_path=CONFIG_PATH,
        execution_run_id=execution_run_id,
    )
    _fail_if_errors(result, "settlement_simulator")
    return {
        "rows_in": rows_in,
        "rows_out": result.get("settlements_inserted", 0),   # settlements only
        "rows_rejected": 0,
        "errors": None,
        "aux": {"batches_inserted": result.get("batches_inserted", 0)},
    }


# Ordered registry: (stage_name, adapter). Phase 9+ stages append here.
STAGES = [
    ("ingestion", run_ingestion_stage),
    ("silver_transactions", run_silver_txn_stage),
    ("settlement_simulator", run_settlement_stage),
]


# ---------------------------------------------------------------------------
# Runner
# ---------------------------------------------------------------------------
def _next_attempt(cur, run_id, stage_name):
    cur.execute(
        """
        SELECT coalesce(max(attempt_number), 0) + 1
        FROM meta.pipeline_stage_run
        WHERE run_id = %s AND stage_name = %s
        """,
        (run_id, stage_name),
    )
    return cur.fetchone()[0]


def _run_stage(conn, run_id, stage_name, adapter):
    """Execute one stage with full logging. Returns True on SUCCESS, False on FAILED."""
    cur = conn.cursor()
    attempt = _next_attempt(cur, run_id, stage_name)
    started = datetime.now(timezone.utc)
    cur.execute(
        """
        INSERT INTO meta.pipeline_stage_run
            (run_id, stage_name, attempt_number, status, started_at)
        VALUES (%s, %s, %s, 'RUNNING', %s)
        RETURNING stage_run_id
        """,
        (run_id, stage_name, attempt, started),
    )
    stage_run_id = cur.fetchone()[0]
    conn.commit()
    logger.info(f"[stage {stage_name}] attempt {attempt} started (stage_run_id={stage_run_id})")

    try:
        metrics = adapter(run_id)
        ended = datetime.now(timezone.utc)
        cur.execute(
            """
            UPDATE meta.pipeline_stage_run
            SET status='SUCCESS', ended_at=%s,
                rows_in=%s, rows_out=%s, rows_rejected=%s
            WHERE stage_run_id=%s
            """,
            (ended, metrics["rows_in"], metrics["rows_out"],
             metrics["rows_rejected"], stage_run_id),
        )
        conn.commit()
        dur = (ended - started).total_seconds()
        aux = f" aux={metrics['aux']}" if metrics.get("aux") else ""
        logger.info(
            f"[stage {stage_name}] SUCCESS in {dur:.1f}s "
            f"rows_in={metrics['rows_in']:,} rows_out={metrics['rows_out']:,} "
            f"rows_rejected={metrics['rows_rejected']}{aux}"
        )
        cur.close()
        return True
    except Exception as e:
        ended = datetime.now(timezone.utc)
        summary = str(e)[:1000]
        cur.execute(
            """
            UPDATE meta.pipeline_stage_run
            SET status='FAILED', ended_at=%s, error_summary=%s
            WHERE stage_run_id=%s
            """,
            (ended, summary, stage_run_id),
        )
        conn.commit()
        logger.error(f"[stage {stage_name}] FAILED: {summary}")
        cur.close()
        return False


def run_pipeline(business_date="2024-01-01"):
    """
    Orchestrate the baseline pipeline: resolve config snapshot, create the
    execution run, run stages fail-fast, finalize pipeline_run.
    Returns the execution_run_id.
    """
    conn = psycopg2.connect(DB)
    cur = conn.cursor()

    # 1. Resolve immutable config snapshot BEFORE creating the run.
    config_snapshot_id = resolve_config_snapshot(cur, CONFIG_PATH)
    conn.commit()

    # 2. Create the execution run (RUNNING).
    started = datetime.now(timezone.utc)
    cur.execute(
        """
        INSERT INTO meta.pipeline_run (business_date, config_snapshot_id, status, started_at)
        VALUES (%s, %s, 'RUNNING', %s)
        RETURNING run_id
        """,
        (business_date, config_snapshot_id, started),
    )
    execution_run_id = cur.fetchone()[0]
    conn.commit()
    cur.close()
    logger.info(f"=== pipeline execution_run_id={execution_run_id} START "
                f"(config_snapshot_id={config_snapshot_id}) ===")

    # 3. Run stages in order, fail-fast.
    all_ok = True
    for stage_name, adapter in STAGES:
        ok = _run_stage(conn, execution_run_id, stage_name, adapter)
        if not ok:
            all_ok = False
            break   # fail-fast: stop subsequent stages

    # 4. Finalize the pipeline_run (always, with ended_at).
    final_status = "SUCCESS" if all_ok else "FAILED"
    cur = conn.cursor()
    cur.execute(
        "UPDATE meta.pipeline_run SET status=%s, ended_at=%s WHERE run_id=%s",
        (final_status, datetime.now(timezone.utc), execution_run_id),
    )
    conn.commit()
    cur.close()
    conn.close()
    logger.info(f"=== pipeline execution_run_id={execution_run_id} {final_status} ===")
    return execution_run_id


if __name__ == "__main__":
    run_pipeline()
