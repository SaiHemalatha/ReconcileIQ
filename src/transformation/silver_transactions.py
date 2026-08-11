"""
ReconcileIQ Silver Transaction Baseline Transformation
Standardizes bronze.raw_transaction into the clean, immutable
silver.transaction_baseline using a single set-based INSERT ... SELECT.

The `bronze_run_id` argument identifies the Bronze/source pipeline run whose
raw rows are being transformed (i.e. which ingestion load to promote to Silver).

Phase 7 rules applied here:
  - Decision 2: transaction_datetime = anchor + (step - 1) hours, UTC.
    The anchor is built as a timezone-aware UTC datetime in Python from the
    config's transaction_anchor_date + transaction_anchor_hour, then bound as a
    parameter -- NEVER cast from a bare date string in SQL (which would depend
    on the DB session timezone).
  - transaction_date is the UTC calendar date of that timestamp.
  - Decision 6: single fabricated currency (USD) from config.
  - is_merchant_dest = name_dest begins with 'M' (PaySim merchant quirk).
Baseline is immutable + idempotent via ON CONFLICT (transaction_id) DO NOTHING.
All 6.36M rows are promoted; settlement-eligibility filtering is NOT done here
(that belongs to the settlement simulator).
"""

import logging
from datetime import datetime, timezone, timedelta

import yaml
import psycopg2

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def build_utc_anchor(config):
    """
    Construct a timezone-aware UTC anchor datetime from config fields.
    transaction_anchor_date is 'YYYY-MM-DD'; transaction_anchor_hour is an int.
    Returns a Python datetime with tzinfo=UTC, safe to bind to a timestamptz.
    """
    date_str = config["transaction_anchor_date"]        # e.g. "2024-01-01"
    hour = int(config.get("transaction_anchor_hour", 0))
    y, m, d = (int(part) for part in date_str.split("-"))
    # tzinfo=timezone.utc makes this an unambiguous UTC instant.
    return datetime(y, m, d, hour, 0, 0, tzinfo=timezone.utc)


def transform_transactions_to_silver(
    db_connection_string,
    config_path,
    bronze_run_id,
):
    """
    Promote bronze.raw_transaction -> silver.transaction_baseline (set-based).

    Args:
        db_connection_string: PostgreSQL connection string.
        config_path: Path to baseline_config.yaml (source of anchor + currency).
        bronze_run_id: The run_id of the Bronze rows to transform.

    Returns:
        dict with keys: rows_inserted, duration_seconds, errors
    """
    start_time = datetime.now(timezone.utc)

    # Load baseline config (single source of truth for business config).
    with open(config_path) as f:
        config = yaml.safe_load(f)

    anchor_utc = build_utc_anchor(config)               # tz-aware UTC datetime
    currency = config["settlement_currency"]            # e.g. "USD"
    logger.info(f"UTC anchor = {anchor_utc.isoformat()}, currency = {currency}")

    # Set-based transform. The (step - 1) hour offset is applied to the bound
    # UTC anchor. Casting to ::date on an AT TIME ZONE 'UTC' expression pins the
    # calendar date to UTC regardless of the DB session timezone.
    sql = """
        WITH inserted AS (
            INSERT INTO silver.transaction_baseline (
                transaction_id, source_row_num, step,
                transaction_datetime, transaction_date,
                txn_type, amount, currency,
                name_orig, old_balance_orig, new_balance_orig,
                name_dest, old_balance_dest, new_balance_dest,
                is_merchant_dest, run_id
            )
            SELECT
                transaction_id,
                source_row_num,
                step,
                (%(anchor)s::timestamptz + ((step - 1) * INTERVAL '1 hour'))
                    AS transaction_datetime,
                (
                    (%(anchor)s::timestamptz + ((step - 1) * INTERVAL '1 hour'))
                    AT TIME ZONE 'UTC'
                )::date AS transaction_date,
                type        AS txn_type,
                amount,
                %(currency)s AS currency,
                "nameOrig"       AS name_orig,
                "oldbalanceOrg"  AS old_balance_orig,
                "newbalanceOrig" AS new_balance_orig,
                "nameDest"       AS name_dest,
                "oldbalanceDest" AS old_balance_dest,
                "newbalanceDest" AS new_balance_dest,
                ("nameDest" LIKE 'M%%') AS is_merchant_dest,
                %(run_id)s AS run_id
            FROM bronze.raw_transaction
            WHERE run_id = %(run_id)s
            ON CONFLICT (transaction_id) DO NOTHING
            RETURNING 1
        )
        SELECT count(*) AS rows_inserted FROM inserted;
    """

    params = {
        "anchor": anchor_utc,       # tz-aware datetime -> bound as timestamptz
        "currency": currency,
        "run_id": bronze_run_id,
    }

    try:
        conn = psycopg2.connect(db_connection_string)
        cursor = conn.cursor()
        cursor.execute(sql, params)
        rows_inserted = cursor.fetchone()[0]   # accurate server-side count
        conn.commit()
        cursor.close()
        conn.close()

        duration = (datetime.now(timezone.utc) - start_time).total_seconds()
        logger.info(f"Inserted {rows_inserted:,} rows into silver.transaction_baseline")
        return {
            "rows_inserted": rows_inserted,
            "duration_seconds": duration,
            "errors": None,
        }
    except Exception as e:
        logger.error(f"Error during Silver transaction transform: {e}")
        return {
            "rows_inserted": 0,
            "duration_seconds": (datetime.now(timezone.utc) - start_time).total_seconds(),
            "errors": str(e),
        }


if __name__ == "__main__":
    result = transform_transactions_to_silver(
        db_connection_string="dbname=reconcileiq user=hema",
        config_path="config/baseline_config.yaml",
        bronze_run_id=1,
    )
    print(result)
