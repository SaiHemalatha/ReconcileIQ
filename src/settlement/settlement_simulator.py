"""
ReconcileIQ Baseline Settlement Simulator
Generates the immutable, healthy baseline settlements from the eligible
silver.transaction_baseline rows, into silver.settlement_batch (parents) and
silver.settlement_baseline (children). Set-based and idempotent.

Phase 7 rules applied here:
  - Decision 1: only PAYMENT/TRANSFER/CASH_OUT/DEBIT are settlement-eligible
    (read from config, not hardcoded); CASH_IN is excluded.
  - Decision 7: settlement_id = 'STL-' + the transaction's 8-digit suffix.
  - Decision 3: deterministic settlement delay in [min, max] hours, derived
    purely from transaction identity + effective_seed (NOT row order / RNG),
    so the same transaction always gets the same delay on any rerun.
  - Decision 5: batch membership by settlement_date; BATCH-YYYYMMDD;
    batch_datetime = that date at 00:00:00 UTC.
  - Decision 6: original_amount = settled_amount = transaction amount; USD.
  - Decision 4: baseline status is always SETTLED.
  - processing_timestamp = settlement_datetime (deterministic, not NOW()).
  - run_id = the run that FIRST created the immutable baseline row (creation
    lineage). ON CONFLICT DO NOTHING never rewrites it on a rerun.

The delay is computed by ONE shared SQL expression (DELAY_EXPR) reused by both
the batch stage and the settlement stage, so their settlement_date can't drift.
"""

import logging
from datetime import datetime, timezone

import yaml
import psycopg2

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# The deterministic delay expression, shared by BOTH insert stages.
#   md5(...) -> 32-bit hex prefix -> bit(32) -> bigint in 0..4294967295
#   %% is an ESCAPED modulo operator (psycopg2 turns %% into a literal %).
#   result: an INTERVAL of [min_delay_minutes .. min+span-1] minutes.
# transaction_id is a column available in the FROM (silver.transaction_baseline).
# ---------------------------------------------------------------------------
DELAY_EXPR = """(
    ('x' || substr(md5(transaction_id || ':' || %(effective_seed)s), 1, 8))::bit(32)::bigint
    %% %(delay_span_minutes)s
    + %(min_delay_minutes)s
) * INTERVAL '1 minute'"""


def load_settlement_params(config_path):
    """
    Read every business parameter this simulator needs from baseline_config.yaml.
    Nothing business-related is hardcoded here.
    Returns a params dict ready to bind to the SQL (plus a couple of ints
    the caller may want to log).
    """
    with open(config_path) as f:
        cfg = yaml.safe_load(f)

    # effective_seed folds the base seed with the delay offset so BOTH config
    # fields matter; bound to SQL as text (for the hash), with a ':' delimiter
    # applied inside DELAY_EXPR.
    effective_seed = int(cfg["seed"]) + int(cfg["delay_seed_offset"])

    # Convert the hour bounds (config) into inclusive minute bounds.
    min_delay_minutes = int(cfg["settlement_delay_min_hours"]) * 60
    max_delay_minutes = int(cfg["settlement_delay_max_hours"]) * 60
    # +1 makes the range inclusive of the max minute.
    delay_span_minutes = max_delay_minutes - min_delay_minutes + 1

    return {
        "effective_seed": str(effective_seed),      # text for md5()
        "min_delay_minutes": min_delay_minutes,
        "delay_span_minutes": delay_span_minutes,
        "eligible_types": list(cfg["eligible_transaction_types"]),  # -> SQL array
        "currency": cfg["settlement_currency"],
    }


def generate_baseline_settlements(db_connection_string, config_path, execution_run_id):
    """
    Generate baseline batches + settlements for the eligible transactions.

    Args:
        db_connection_string: PostgreSQL connection string.
        config_path: Path to baseline_config.yaml.
        execution_run_id: the CURRENT pipeline execution. Stamped as creation
            lineage on newly inserted batch/settlement rows and used for run/stage
            logging. NOT used to filter the source (all eligible baseline txns read).

    Returns:
        dict: batches_inserted, settlements_inserted, duration_seconds, errors
    """
    start_time = datetime.now(timezone.utc)
    params = load_settlement_params(config_path)
    # execution_run_id stamps creation lineage on NEW batch/settlement rows
    # (via %(run_id)s in the INSERTs) and feeds run/stage logging. It MUST NOT
    # filter the source population (both stages read all eligible baseline txns).
    params["run_id"] = execution_run_id

    # ---- STAGE 1: parent batches (one per distinct settlement_date) ----
    # elig computes each eligible transaction's settlement_datetime via the
    # shared DELAY_EXPR; calc derives its UTC settlement_date; we then insert
    # the DISTINCT batch dates. batch_datetime is built with an explicit +00
    # so it is exactly midnight UTC regardless of DB session timezone.
    batch_sql = f"""
        WITH elig AS (
            SELECT
                transaction_id,
                (transaction_datetime + {DELAY_EXPR}) AS settlement_datetime
            -- Source = ALL settlement-eligible baseline txns. No execution_run_id
            -- filter: existing baseline rows keep their original creation run_id.
            FROM silver.transaction_baseline
            WHERE txn_type = ANY(%(eligible_types)s)
        ),
        calc AS (
            SELECT (settlement_datetime AT TIME ZONE 'UTC')::date AS settlement_date
            FROM elig
        ),
        ins AS (
            INSERT INTO silver.settlement_batch (
                settlement_batch_id, batch_status, batch_datetime, run_id
            )
            SELECT DISTINCT
                'BATCH-' || to_char(settlement_date, 'YYYYMMDD'),
                'SETTLED',
                (settlement_date::text || ' 00:00:00+00')::timestamptz,
                %(run_id)s
            FROM calc
            ON CONFLICT (settlement_batch_id) DO NOTHING
            RETURNING 1
        )
SELECT count(*) FROM ins;
    """

    # ---- STAGE 2: child settlements (one per eligible transaction) ----
    # Same elig/DELAY_EXPR so settlement_datetime (and thus settlement_date and
    # the batch id it points at) is identical to Stage 1 -> FK always resolves.
    settlement_sql = f"""
        WITH elig AS (
            SELECT
                transaction_id,
                amount,
                (transaction_datetime + {DELAY_EXPR}) AS settlement_datetime
            -- Same full eligible population as the batch stage (no run filter),
            -- so settlement_date + batch id derived here match Stage 1 exactly.
            FROM silver.transaction_baseline
            WHERE txn_type = ANY(%(eligible_types)s)
        ),
        calc AS (
            SELECT
                transaction_id,
                amount,
                settlement_datetime,
                (settlement_datetime AT TIME ZONE 'UTC')::date AS settlement_date
            FROM elig
        ),
        ins AS (
            INSERT INTO silver.settlement_baseline (
                settlement_id, transaction_id, settlement_batch_id,
                settlement_datetime, settlement_date,
                original_amount, settled_amount, settlement_status,
                settlement_currency, processing_timestamp, run_id
            )
            SELECT
                'STL-' || substr(transaction_id, 5),  -- reuse 8-digit suffix
                transaction_id,
                'BATCH-' || to_char(settlement_date, 'YYYYMMDD'),
                settlement_datetime,
                settlement_date,
                amount,                                -- original_amount
                amount,                                -- settled_amount (healthy)
                'SETTLED',
                %(currency)s,
                settlement_datetime,                   -- processing_timestamp
                %(run_id)s
            FROM calc
            ON CONFLICT (settlement_id) DO NOTHING
            RETURNING 1
        )
        SELECT count(*) FROM ins;
    """

    try:
        conn = psycopg2.connect(db_connection_string)
        cursor = conn.cursor()

        # Stage 1 must commit before Stage 2 so the FK (settlement -> batch) resolves.
        cursor.execute(batch_sql, params)
        batches_inserted = cursor.fetchone()[0]
        conn.commit()
        logger.info(f"Inserted {batches_inserted:,} settlement batches")

        cursor.execute(settlement_sql, params)
        settlements_inserted = cursor.fetchone()[0]
        conn.commit()
        logger.info(f"Inserted {settlements_inserted:,} baseline settlements")

        cursor.close()
        conn.close()

        duration = (datetime.now(timezone.utc) - start_time).total_seconds()
        return {
            "batches_inserted": batches_inserted,
            "settlements_inserted": settlements_inserted,
            "duration_seconds": duration,
            "errors": None,
        }
    except Exception as e:
        logger.error(f"Error during settlement generation: {e}")
        return {
            "batches_inserted": 0,
            "settlements_inserted": 0,
            "duration_seconds": (datetime.now(timezone.utc) - start_time).total_seconds(),
            "errors": str(e),
        }


if __name__ == "__main__":
    result = generate_baseline_settlements(
        db_connection_string="dbname=reconcileiq user=hema",
        config_path="config/baseline_config.yaml",
        execution_run_id=1,
    )
    print(result)
