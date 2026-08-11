"""
ReconcileIQ Ingestion Module
Loads PaySim from the raw CSV into bronze.raw_transaction with deterministic
transaction IDs, lineage stamps, and audit columns. Idempotent via primary key.
"""

import pandas as pd
from pathlib import Path
from datetime import datetime, timezone
import logging
import psycopg2
from psycopg2.extras import execute_batch

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def generate_transaction_id(source_row_num):
    """
    Generate deterministic transaction_id from source row number.
    Format: TXN-00000001, TXN-00000002, etc.
    source_row_num is 1-based (row 1 of the CSV after header = source_row_num 1).
    """
    return f"TXN-{source_row_num:08d}"


def load_paysim_to_bronze(
    csv_path,
    db_connection_string,
    run_id,
    source_system_id,
    source_file_name="PS_20174392719_1491204439457_log.csv",
):
    """
    Load PaySim CSV into bronze.raw_transaction.
    
    Args:
        csv_path: Path to the PaySim CSV file.
        db_connection_string: PostgreSQL connection string (e.g., "dbname=reconcileiq user=hema").
        run_id: The pipeline run_id from meta.pipeline_run.
        source_system_id: Source system identifier (1 = operational).
        source_file_name: Human-readable name of the source file.
    
    Returns:
        dict with keys: rows_loaded, duration_seconds, errors
    """
    logger.info(f"Starting PaySim ingestion from {csv_path}")
    start_time = datetime.now(timezone.utc)
    
    # Load the CSV.
    df = pd.read_csv(csv_path)
    source_rows_read = len(df)   # source population, for stage rows_in
    logger.info(f"Loaded {source_rows_read:,} rows from CSV")
    
    # Add lineage columns.
    # source_row_num is 1-based (row index + 1, since CSV is 0-indexed after header).
    df["source_row_num"] = range(1, len(df) + 1)
    df["transaction_id"] = df["source_row_num"].apply(generate_transaction_id)
    df["run_id"] = run_id
    df["source_system_id"] = source_system_id
    df["source_file"] = source_file_name
    df["ingested_at"] = datetime.now(timezone.utc).isoformat()
    
    # Map PaySim column names to bronze schema (preserve exact casing).
    # PaySim: step, type, amount, nameOrig, oldbalanceOrg, newbalanceOrig,
    #         nameDest, oldbalanceDest, newbalanceDest, isFraud, isFlaggedFraud
    # Bronze expects the same (exact case preserved).
    
    # Prepare for insert: order columns to match bronze.raw_transaction schema.
    insert_cols = [
        "source_row_num",
        "transaction_id",
        "step",
        "type",
        "amount",
        "nameOrig",
        "oldbalanceOrg",
        "newbalanceOrig",
        "nameDest",
        "oldbalanceDest",
        "newbalanceDest",
        "isFraud",
        "isFlaggedFraud",
        "run_id",
        "source_system_id",
        "source_file",
        "ingested_at",
    ]
    
    df_insert = df[insert_cols].copy()
    
    # Convert to tuples for batch insert.
    records = [tuple(row) for row in df_insert.values]
    
    # Connect and insert.
    try:
        conn = psycopg2.connect(db_connection_string)
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM bronze.raw_transaction")
        rows_before = cursor.fetchone()[0]
        
        insert_sql = """
            INSERT INTO bronze.raw_transaction (
                source_row_num, transaction_id, step, type, amount,
                "nameOrig", "oldbalanceOrg", "newbalanceOrig",
                "nameDest", "oldbalanceDest", "newbalanceDest",
                "isFraud", "isFlaggedFraud",
                run_id, source_system_id, source_file, ingested_at
            ) VALUES (
                %s, %s, %s, %s, %s,
                %s, %s, %s,
                %s, %s, %s,
                %s, %s,
                %s, %s, %s, %s
            )
            ON CONFLICT (transaction_id) DO NOTHING
        """
        
        # Batch insert for efficiency.
        execute_batch(cursor, insert_sql, records, page_size=1000)
        conn.commit()
        
        cursor.execute("SELECT COUNT(*) FROM bronze.raw_transaction")
        rows_after = cursor.fetchone()[0]
        rows_affected = rows_after - rows_before
        logger.info(f"Inserted {rows_affected:,} rows into bronze.raw_transaction")
        
        cursor.close()
        conn.close()
        
        duration = (datetime.now(timezone.utc) - start_time).total_seconds()
        
        return {
            "rows_loaded": rows_affected,
            "source_rows_read": source_rows_read,
            "duration_seconds": duration,
            "errors": None,
        }
    
    except Exception as e:
        logger.error(f"Error during ingestion: {e}")
        return {
            "rows_loaded": 0,
            "duration_seconds": (datetime.now(timezone.utc) - start_time).total_seconds(),
            "errors": str(e),
        }


if __name__ == "__main__":
    # Example usage (would be called by run_pipeline.py in Phase 8 build).
    csv_path = Path("data/PS_20174392719_1491204439457_log.csv")
    db_conn = "dbname=reconcileiq user=hema"
    run_id = 1  # placeholder; real run_id comes from meta.pipeline_run
    source_system_id = 1  # operational system
    
    result = load_paysim_to_bronze(csv_path, db_conn, run_id, source_system_id)
    print(result)
