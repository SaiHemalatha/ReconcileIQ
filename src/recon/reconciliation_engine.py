"""
ReconcileIQ Phase 11 — production reconciliation engine.

The engine consumes only:
    silver.transaction_working
    silver.settlement_working

It must never consume hidden anomaly ground truth.

Execution model:
- run-scoped
- set-based PostgreSQL processing
- exact config-version validation
- same-run retry by delete + rebuild inside one transaction
- failure rollback preserves the previous successful output
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

import psycopg2
import psycopg2.extras
import yaml


DB_DSN = os.getenv(
    "RECONCILEIQ_DB_DSN",
    "dbname=reconcileiq user=hema",
)

DEFAULT_RECON_CONFIG = Path("config/recon_config.yaml")

EXPECTED_EXCEPTION_STATUSES = (
    "DUPLICATE_TRANSACTION",
    "DUPLICATE_SETTLEMENT",
    "AMOUNT_MISMATCH",
    "LATE_SETTLEMENT",
    "SETTLEMENT_FAILED",
    "PENDING_BEYOND_SLA",
    "MISSING_SETTLEMENT",
    "INVALID_REFERENCE",
    "ORPHAN_SETTLEMENT",
)

EXPECTED_PRIMARY_PRECEDENCE = EXPECTED_EXCEPTION_STATUSES

ALLOWED_SEVERITIES = {
    "Critical",
    "High",
    "Medium",
    "Low",
}


class ReconciliationConfigError(ValueError):
    """Raised when production reconciliation configuration is invalid."""


@dataclass(frozen=True)
class ReconConfig:
    version: str
    eligible_transaction_types: tuple[str, ...]
    settlement_sla_hours: int
    amount_tolerance: Decimal
    transaction_id_regex: str
    primary_status_precedence: tuple[str, ...]
    severity: dict[str, str]


def load_recon_config(
    path: str | Path = DEFAULT_RECON_CONFIG,
) -> ReconConfig:
    path = Path(path)

    if not path.is_file():
        raise ReconciliationConfigError(
            f"reconciliation config not found: {path}"
        )

    raw = yaml.safe_load(path.read_text(encoding="utf-8"))

    if not isinstance(raw, dict):
        raise ReconciliationConfigError(
            "reconciliation config must be a mapping"
        )

    version = str(raw.get("version", "")).strip()

    if not version:
        raise ReconciliationConfigError(
            "version is required"
        )

    eligible = raw.get("eligible_transaction_types")

    if (
        not isinstance(eligible, list)
        or not eligible
        or not all(
            isinstance(value, str) and value.strip()
            for value in eligible
        )
    ):
        raise ReconciliationConfigError(
            "eligible_transaction_types must be a non-empty string list"
        )

    if len(set(eligible)) != len(eligible):
        raise ReconciliationConfigError(
            "eligible_transaction_types contains duplicates"
        )

    try:
        sla_hours = int(raw["settlement_sla_hours"])
    except (KeyError, TypeError, ValueError) as exc:
        raise ReconciliationConfigError(
            "settlement_sla_hours must be an integer"
        ) from exc

    if sla_hours <= 0:
        raise ReconciliationConfigError(
            "settlement_sla_hours must be > 0"
        )

    try:
        tolerance = Decimal(str(raw["amount_tolerance"]))
    except (KeyError, TypeError, ValueError) as exc:
        raise ReconciliationConfigError(
            "amount_tolerance must be numeric"
        ) from exc

    if tolerance < 0:
        raise ReconciliationConfigError(
            "amount_tolerance must be >= 0"
        )

    txn_regex = str(
        raw.get("transaction_id_regex", "")
    ).strip()

    if not txn_regex:
        raise ReconciliationConfigError(
            "transaction_id_regex is required"
        )

    try:
        re.compile(txn_regex)
    except re.error as exc:
        raise ReconciliationConfigError(
            f"invalid transaction_id_regex: {exc}"
        ) from exc

    precedence_raw = raw.get(
        "primary_status_precedence"
    )

    if not isinstance(precedence_raw, list):
        raise ReconciliationConfigError(
            "primary_status_precedence must be a list"
        )

    precedence = tuple(
        str(value)
        for value in precedence_raw
    )

    if precedence != EXPECTED_PRIMARY_PRECEDENCE:
        raise ReconciliationConfigError(
            "primary_status_precedence must exactly equal "
            f"{EXPECTED_PRIMARY_PRECEDENCE!r}"
        )

    severity_raw = raw.get("severity")

    if not isinstance(severity_raw, dict):
        raise ReconciliationConfigError(
            "severity must be a mapping"
        )

    severity = {
        str(key): str(value)
        for key, value in severity_raw.items()
    }

    if set(severity) != set(
        EXPECTED_EXCEPTION_STATUSES
    ):
        raise ReconciliationConfigError(
            "severity keys must exactly match reconciliation "
            "exception statuses"
        )

    invalid_severity = {
        key: value
        for key, value in severity.items()
        if value not in ALLOWED_SEVERITIES
    }

    if invalid_severity:
        raise ReconciliationConfigError(
            f"invalid severity values: {invalid_severity}"
        )

    return ReconConfig(
        version=version,
        eligible_transaction_types=tuple(eligible),
        settlement_sla_hours=sla_hours,
        amount_tolerance=tolerance,
        transaction_id_regex=txn_regex,
        primary_status_precedence=precedence,
        severity=severity,
    )


def _set_recon_role(cur: Any) -> None:
    cur.execute("SET ROLE reconcileiq_recon")

    cur.execute("SELECT current_role")
    actual_role = cur.fetchone()["current_role"]

    if actual_role != "reconcileiq_recon":
        raise RuntimeError(
            "failed to enter reconcileiq_recon role: "
            f"{actual_role!r}"
        )


def _load_run_context(
    cur: Any,
    run_id: int,
) -> dict[str, Any]:
    cur.execute(
        """
        SELECT
            pr.run_id,
            pr.business_date,
            pr.status AS pipeline_status,
            cs.config_snapshot_id,
            cs.config_version
        FROM meta.pipeline_run pr
        JOIN meta.config_snapshot cs
          ON cs.config_snapshot_id =
             pr.config_snapshot_id
        WHERE pr.run_id = %s
        """,
        (run_id,),
    )

    row = cur.fetchone()

    if row is None:
        raise RuntimeError(
            f"pipeline run not found: {run_id}"
        )

    return dict(row)


def _validate_run_context(
    context: dict[str, Any],
    cfg: ReconConfig,
) -> None:
    if context["config_version"] != cfg.version:
        raise RuntimeError(
            "reconciliation config version mismatch: "
            f"run={context['config_version']!r}, "
            f"engine={cfg.version!r}"
        )


def _working_counts(
    cur: Any,
    run_id: int,
) -> tuple[int, int]:
    cur.execute(
        """
        SELECT
            (
                SELECT COUNT(*)
                FROM silver.transaction_working
                WHERE run_id = %s
            ) AS transaction_rows,
            (
                SELECT COUNT(*)
                FROM silver.settlement_working
                WHERE run_id = %s
            ) AS settlement_rows
        """,
        (run_id, run_id),
    )

    row = cur.fetchone()

    return (
        int(row["transaction_rows"]),
        int(row["settlement_rows"]),
    )


def _validate_working_feeds(
    cur: Any,
    run_id: int,
) -> tuple[int, int]:
    transaction_rows, settlement_rows = (
        _working_counts(cur, run_id)
    )

    if transaction_rows <= 0:
        raise RuntimeError(
            f"run {run_id} has no transaction working rows"
        )

    if settlement_rows <= 0:
        raise RuntimeError(
            f"run {run_id} has no settlement working rows"
        )

    return transaction_rows, settlement_rows


def _clear_prior_run_output(
    cur: Any,
    run_id: int,
) -> None:
    """
    Remove prior output for this run only.

    This occurs inside the same transaction as the rebuild.
    Therefore a failed retry rolls back the deletes and restores
    the previous successful reconciliation output unchanged.
    """

    cur.execute(
        """
        DELETE FROM
            recon.reconciliation_exception_participant rep
        USING recon.reconciliation_exception re
        WHERE
            rep.recon_exception_id =
                re.recon_exception_id
            AND re.run_id = %s
        """,
        (run_id,),
    )

    cur.execute(
        """
        DELETE FROM recon.reconciliation_exception
        WHERE run_id = %s
        """,
        (run_id,),
    )

    cur.execute(
        """
        DELETE FROM
            recon.reconciliation_participant rp
        USING recon.reconciliation_result rr
        WHERE
            rp.reconciliation_id =
                rr.reconciliation_id
            AND rr.run_id = %s
        """,
        (run_id,),
    )

    cur.execute(
        """
        DELETE FROM recon.reconciliation_result
        WHERE run_id = %s
        """,
        (run_id,),
    )

    cur.execute(
        """
        DELETE FROM recon.reconciliation_run
        WHERE run_id = %s
        """,
        (run_id,),
    )


def _create_reconciliation_run(
    cur: Any,
    run_id: int,
) -> int:
    cur.execute(
        """
        INSERT INTO recon.reconciliation_run (
            run_id,
            status
        )
        VALUES (%s, 'RUNNING')
        RETURNING reconciliation_run_id
        """,
        (run_id,),
    )

    return int(
        cur.fetchone()["reconciliation_run_id"]
    )


def _create_case_work_table(
    cur: Any,
    run_id: int,
    cfg: ReconConfig,
) -> dict[str, int]:
    """
    Build one temporary row per reconciliation business case.

    Candidate universe:
    1. one case per distinct settlement-eligible transaction_id
    2. one settlement-only case per malformed transaction reference
    3. one settlement-only case per valid-looking but globally unresolved
       transaction reference

    Deferred cases:
    - no settlement yet AND run observation time is still within SLA
    - PENDING settlement whose own processing_timestamp is within SLA

    Deferred cases remain visible in reconciliation_run counts but do not
    become reconciliation_result rows yet.
    """

    eligible_types = list(
        cfg.eligible_transaction_types
    )

    cur.execute(
        """
        SELECT MAX(processing_timestamp) AS observation_ts
        FROM silver.settlement_working
        WHERE run_id = %s
        """,
        (run_id,),
    )

    observation_ts = cur.fetchone()[
        "observation_ts"
    ]

    if observation_ts is None:
        raise RuntimeError(
            f"run {run_id} has no settlement observation timestamp"
        )

    cur.execute(
        """
        CREATE TEMP TABLE tmp_recon_txn_agg
        ON COMMIT DROP
        AS
        SELECT
            t.transaction_id,
            COUNT(*)::BIGINT AS txn_row_count,
            MIN(t.transaction_datetime) AS transaction_datetime,
            MIN(t.amount) AS transaction_amount,
            MIN(t.currency) AS transaction_currency,
            MIN(t.txn_type) AS txn_type
        FROM silver.transaction_working t
        WHERE
            t.run_id = %s
            AND t.txn_type = ANY(%s)
        GROUP BY t.transaction_id
        """,
        (run_id, eligible_types),
    )

    cur.execute(
        """
        CREATE INDEX
            tmp_recon_txn_agg_txn_id_idx
        ON tmp_recon_txn_agg(transaction_id)
        """
    )

    cur.execute(
        """
        CREATE TEMP TABLE tmp_recon_stl_id_counts
        ON COMMIT DROP
        AS
        SELECT
            settlement_id,
            COUNT(*)::BIGINT AS settlement_id_count
        FROM silver.settlement_working
        WHERE run_id = %s
        GROUP BY settlement_id
        """,
        (run_id,),
    )

    cur.execute(
        """
        CREATE INDEX
            tmp_recon_stl_id_counts_idx
        ON tmp_recon_stl_id_counts(settlement_id)
        """
    )

    cur.execute(
        """
        CREATE TEMP TABLE tmp_recon_stl_by_ref
        ON COMMIT DROP
        AS
        SELECT
            s.transaction_id AS transaction_ref,
            COUNT(*)::BIGINT AS stl_row_count,
            MIN(s.settlement_id) AS settlement_id,
            MIN(s.settlement_datetime)
                AS min_settlement_datetime,
            MAX(s.settlement_datetime)
                AS max_settlement_datetime,
            MIN(s.processing_timestamp)
                AS min_processing_timestamp,
            MAX(s.processing_timestamp)
                AS max_processing_timestamp,
            MIN(s.original_amount)
                AS min_original_amount,
            MAX(s.original_amount)
                AS max_original_amount,
            MIN(s.settled_amount)
                AS min_settled_amount,
            MAX(s.settled_amount)
                AS max_settled_amount,
            BOOL_OR(
                s.settlement_status = 'FAILED'
            ) AS has_failed,
            BOOL_OR(
                s.settlement_status = 'PENDING'
            ) AS has_pending,
            BOOL_OR(
                s.settlement_status = 'SETTLED'
            ) AS has_settled,
            MAX(c.settlement_id_count)
                AS max_settlement_id_count
        FROM silver.settlement_working s
        JOIN tmp_recon_stl_id_counts c
          ON c.settlement_id = s.settlement_id
        WHERE s.run_id = %s
        GROUP BY s.transaction_id
        """,
        (run_id,),
    )

    cur.execute(
        """
        CREATE INDEX
            tmp_recon_stl_by_ref_idx
        ON tmp_recon_stl_by_ref(transaction_ref)
        """
    )

    cur.execute(
        """
        CREATE TEMP TABLE tmp_recon_all_txn_ids
        ON COMMIT DROP
        AS
        SELECT DISTINCT transaction_id
        FROM silver.transaction_working
        WHERE run_id = %s
        """,
        (run_id,),
    )

    cur.execute(
        """
        CREATE INDEX
            tmp_recon_all_txn_ids_idx
        ON tmp_recon_all_txn_ids(transaction_id)
        """,
    )

    cur.execute(
        """
        CREATE TEMP TABLE tmp_recon_case
        (
            case_key TEXT PRIMARY KEY,
            case_kind TEXT NOT NULL,
            transaction_id TEXT,
            settlement_id TEXT,

            txn_row_count BIGINT NOT NULL DEFAULT 0,
            stl_row_count BIGINT NOT NULL DEFAULT 0,
            max_settlement_id_count BIGINT NOT NULL DEFAULT 0,

            txn_type TEXT,
            transaction_datetime TIMESTAMPTZ,
            transaction_amount NUMERIC(18,2),

            min_settled_amount NUMERIC(18,2),
            max_settled_amount NUMERIC(18,2),

            has_duplicate_transaction BOOLEAN NOT NULL DEFAULT FALSE,
            has_duplicate_settlement BOOLEAN NOT NULL DEFAULT FALSE,
            has_amount_mismatch BOOLEAN NOT NULL DEFAULT FALSE,
            has_late_settlement BOOLEAN NOT NULL DEFAULT FALSE,
            has_settlement_failed BOOLEAN NOT NULL DEFAULT FALSE,
            has_pending_beyond_sla BOOLEAN NOT NULL DEFAULT FALSE,
            has_missing_settlement BOOLEAN NOT NULL DEFAULT FALSE,
            has_invalid_reference BOOLEAN NOT NULL DEFAULT FALSE,
            has_orphan_settlement BOOLEAN NOT NULL DEFAULT FALSE,

            is_deferred BOOLEAN NOT NULL DEFAULT FALSE,

            duplicate_transaction_var NUMERIC(18,2) NOT NULL DEFAULT 0,
            duplicate_settlement_var NUMERIC(18,2) NOT NULL DEFAULT 0,
            amount_mismatch_var NUMERIC(18,2) NOT NULL DEFAULT 0,
            late_settlement_var NUMERIC(18,2) NOT NULL DEFAULT 0,
            settlement_failed_var NUMERIC(18,2) NOT NULL DEFAULT 0,
            pending_beyond_sla_var NUMERIC(18,2) NOT NULL DEFAULT 0,
            missing_settlement_var NUMERIC(18,2) NOT NULL DEFAULT 0,
            invalid_reference_var NUMERIC(18,2) NOT NULL DEFAULT 0,
            orphan_settlement_var NUMERIC(18,2) NOT NULL DEFAULT 0,

            primary_status TEXT,
            value_at_risk NUMERIC(18,2) NOT NULL DEFAULT 0
        )
        """
    )

    cur.execute(
        """
        INSERT INTO tmp_recon_case (
            case_key,
            case_kind,
            transaction_id,
            settlement_id,
            txn_row_count,
            stl_row_count,
            max_settlement_id_count,
            txn_type,
            transaction_datetime,
            transaction_amount,
            min_settled_amount,
            max_settled_amount,
            has_duplicate_transaction,
            has_duplicate_settlement,
            has_amount_mismatch,
            has_late_settlement,
            has_settlement_failed,
            has_pending_beyond_sla,
            has_missing_settlement,
            is_deferred,
            duplicate_transaction_var,
            duplicate_settlement_var,
            amount_mismatch_var,
            late_settlement_var,
            settlement_failed_var,
            pending_beyond_sla_var,
            missing_settlement_var
        )
        SELECT
            'TXN:' || t.transaction_id,
            'TRANSACTION',
            t.transaction_id,
            s.settlement_id,
            t.txn_row_count,
            COALESCE(s.stl_row_count, 0),
            COALESCE(
                s.max_settlement_id_count,
                0
            ),
            t.txn_type,
            t.transaction_datetime,
            t.transaction_amount,
            s.min_settled_amount,
            s.max_settled_amount,

            t.txn_row_count > 1,

            COALESCE(
                s.max_settlement_id_count,
                0
            ) > 1,

            CASE
                WHEN s.transaction_ref IS NULL
                    THEN FALSE
                ELSE
                    GREATEST(
                        ABS(
                            COALESCE(
                                s.min_settled_amount,
                                t.transaction_amount
                            )
                            - t.transaction_amount
                        ),
                        ABS(
                            COALESCE(
                                s.max_settled_amount,
                                t.transaction_amount
                            )
                            - t.transaction_amount
                        )
                    ) > %s
            END,

            CASE
                WHEN
                    s.has_settled
                    AND s.max_settlement_datetime
                        > t.transaction_datetime
                          + (%s * INTERVAL '1 hour')
                THEN TRUE
                ELSE FALSE
            END,

            COALESCE(
                s.has_failed,
                FALSE
            ),

            CASE
                WHEN
                    COALESCE(
                        s.has_pending,
                        FALSE
                    )
                    AND s.max_processing_timestamp
                        > t.transaction_datetime
                          + (%s * INTERVAL '1 hour')
                THEN TRUE
                ELSE FALSE
            END,

            CASE
                WHEN
                    s.transaction_ref IS NULL
                    AND %s
                        > t.transaction_datetime
                          + (%s * INTERVAL '1 hour')
                THEN TRUE
                ELSE FALSE
            END,

            CASE
                WHEN
                    s.transaction_ref IS NULL
                    AND %s
                        <= t.transaction_datetime
                           + (%s * INTERVAL '1 hour')
                THEN TRUE

                WHEN
                    COALESCE(
                        s.has_pending,
                        FALSE
                    )
                    AND NOT (
                        s.max_processing_timestamp
                            > t.transaction_datetime
                              + (%s * INTERVAL '1 hour')
                    )
                THEN TRUE

                ELSE FALSE
            END,

            GREATEST(
                t.txn_row_count - 1,
                0
            )
            * COALESCE(
                ABS(t.transaction_amount),
                0
            ),

            GREATEST(
                COALESCE(s.stl_row_count, 0) - 1,
                0
            )
            * COALESCE(
                ABS(
                    s.max_settled_amount
                ),
                ABS(
                    t.transaction_amount
                ),
                0
            ),

            CASE
                WHEN s.transaction_ref IS NULL
                    THEN 0
                ELSE
                    GREATEST(
                        ABS(
                            COALESCE(
                                s.min_settled_amount,
                                t.transaction_amount
                            )
                            - t.transaction_amount
                        ),
                        ABS(
                            COALESCE(
                                s.max_settled_amount,
                                t.transaction_amount
                            )
                            - t.transaction_amount
                        )
                    )
            END,

            CASE
                WHEN
                    s.has_settled
                    AND s.max_settlement_datetime
                        > t.transaction_datetime
                          + (%s * INTERVAL '1 hour')
                THEN COALESCE(
                    ABS(t.transaction_amount),
                    0
                )
                ELSE 0
            END,

            CASE
                WHEN COALESCE(
                    s.has_failed,
                    FALSE
                )
                THEN COALESCE(
                    ABS(t.transaction_amount),
                    0
                )
                ELSE 0
            END,

            CASE
                WHEN
                    COALESCE(
                        s.has_pending,
                        FALSE
                    )
                    AND s.max_processing_timestamp
                        > t.transaction_datetime
                          + (%s * INTERVAL '1 hour')
                THEN COALESCE(
                    ABS(t.transaction_amount),
                    0
                )
                ELSE 0
            END,

            CASE
                WHEN
                    s.transaction_ref IS NULL
                    AND %s
                        > t.transaction_datetime
                          + (%s * INTERVAL '1 hour')
                THEN COALESCE(
                    ABS(t.transaction_amount),
                    0
                )
                ELSE 0
            END

        FROM tmp_recon_txn_agg t
        LEFT JOIN tmp_recon_stl_by_ref s
          ON s.transaction_ref =
             t.transaction_id
        """,
        (
            cfg.amount_tolerance,
            cfg.settlement_sla_hours,
            cfg.settlement_sla_hours,
            observation_ts,
            cfg.settlement_sla_hours,
            observation_ts,
            cfg.settlement_sla_hours,
            cfg.settlement_sla_hours,
            cfg.settlement_sla_hours,
            cfg.settlement_sla_hours,
            observation_ts,
            cfg.settlement_sla_hours,
        ),
    )

    cur.execute(
        """
        INSERT INTO tmp_recon_case (
            case_key,
            case_kind,
            transaction_id,
            settlement_id,
            stl_row_count,
            max_settlement_id_count,
            min_settled_amount,
            max_settled_amount,
            has_invalid_reference,
            invalid_reference_var
        )
        SELECT
            'INVALID:' ||
                COALESCE(
                    s.transaction_ref,
                    '<NULL>'
                ),
            'INVALID_REFERENCE',
            NULL,
            s.settlement_id,
            s.stl_row_count,
            s.max_settlement_id_count,
            s.min_settled_amount,
            s.max_settled_amount,
            TRUE,
            COALESCE(
                ABS(s.max_settled_amount),
                ABS(s.max_original_amount),
                0
            )
        FROM tmp_recon_stl_by_ref s
        WHERE
            s.transaction_ref IS NULL
            OR s.transaction_ref !~ %s
        """,
        (
            cfg.transaction_id_regex,
        ),
    )

    cur.execute(
        """
        INSERT INTO tmp_recon_case (
            case_key,
            case_kind,
            transaction_id,
            settlement_id,
            stl_row_count,
            max_settlement_id_count,
            min_settled_amount,
            max_settled_amount,
            has_orphan_settlement,
            orphan_settlement_var
        )
        SELECT
            'ORPHAN:' ||
                s.transaction_ref,
            'ORPHAN_SETTLEMENT',
            NULL,
            s.settlement_id,
            s.stl_row_count,
            s.max_settlement_id_count,
            s.min_settled_amount,
            s.max_settled_amount,
            TRUE,
            COALESCE(
                ABS(s.max_settled_amount),
                ABS(s.max_original_amount),
                0
            )
        FROM tmp_recon_stl_by_ref s
        LEFT JOIN tmp_recon_all_txn_ids a
          ON a.transaction_id =
             s.transaction_ref
        WHERE
            s.transaction_ref ~ %s
            AND a.transaction_id IS NULL
        """,
        (
            cfg.transaction_id_regex,
        ),
    )

    cur.execute(
        """
        UPDATE tmp_recon_case
        SET
            primary_status = CASE
                WHEN is_deferred
                    THEN NULL
                WHEN has_duplicate_transaction
                    THEN 'DUPLICATE_TRANSACTION'
                WHEN has_duplicate_settlement
                    THEN 'DUPLICATE_SETTLEMENT'
                WHEN has_amount_mismatch
                    THEN 'AMOUNT_MISMATCH'
                WHEN has_late_settlement
                    THEN 'LATE_SETTLEMENT'
                WHEN has_settlement_failed
                    THEN 'SETTLEMENT_FAILED'
                WHEN has_pending_beyond_sla
                    THEN 'PENDING_BEYOND_SLA'
                WHEN has_missing_settlement
                    THEN 'MISSING_SETTLEMENT'
                WHEN has_invalid_reference
                    THEN 'INVALID_REFERENCE'
                WHEN has_orphan_settlement
                    THEN 'ORPHAN_SETTLEMENT'
                ELSE 'MATCHED'
            END,

            value_at_risk = CASE
                WHEN is_deferred
                    THEN 0
                WHEN has_duplicate_transaction
                    THEN duplicate_transaction_var
                WHEN has_duplicate_settlement
                    THEN duplicate_settlement_var
                WHEN has_amount_mismatch
                    THEN amount_mismatch_var
                WHEN has_late_settlement
                    THEN late_settlement_var
                WHEN has_settlement_failed
                    THEN settlement_failed_var
                WHEN has_pending_beyond_sla
                    THEN pending_beyond_sla_var
                WHEN has_missing_settlement
                    THEN missing_settlement_var
                WHEN has_invalid_reference
                    THEN invalid_reference_var
                WHEN has_orphan_settlement
                    THEN orphan_settlement_var
                ELSE 0
            END
        """
    )

    cur.execute(
        """
        SELECT
            COUNT(*)::BIGINT AS eligible_count,
            COUNT(*) FILTER (
                WHERE NOT is_deferred
            )::BIGINT AS evaluated_count,
            COUNT(*) FILTER (
                WHERE is_deferred
            )::BIGINT AS deferred_count,
            COUNT(*) FILTER (
                WHERE
                    NOT is_deferred
                    AND primary_status = 'MATCHED'
            )::BIGINT AS matched_count,
            COUNT(*) FILTER (
                WHERE
                    NOT is_deferred
                    AND primary_status <> 'MATCHED'
            )::BIGINT AS exception_count
        FROM tmp_recon_case
        """
    )

    row = cur.fetchone()

    return {
        "eligible_count": int(
            row["eligible_count"]
        ),
        "evaluated_count": int(
            row["evaluated_count"]
        ),
        "deferred_count": int(
            row["deferred_count"]
        ),
        "matched_count": int(
            row["matched_count"]
        ),
        "exception_count": int(
            row["exception_count"]
        ),
    }


def _assert_case_invariants(
    cur: Any,
) -> None:
    cur.execute(
        """
        SELECT COUNT(*) AS bad_count
        FROM tmp_recon_case
        WHERE
            (
                is_deferred
                AND primary_status IS NOT NULL
            )
            OR
            (
                NOT is_deferred
                AND primary_status IS NULL
            )
            OR
            (
                primary_status = 'MATCHED'
                AND (
                    has_duplicate_transaction
                    OR has_duplicate_settlement
                    OR has_amount_mismatch
                    OR has_late_settlement
                    OR has_settlement_failed
                    OR has_pending_beyond_sla
                    OR has_missing_settlement
                    OR has_invalid_reference
                    OR has_orphan_settlement
                )
            )
        """
    )

    bad_count = int(
        cur.fetchone()["bad_count"]
    )

    if bad_count != 0:
        raise RuntimeError(
            "reconciliation case invariant failure: "
            f"{bad_count} invalid temporary cases"
        )


def _case_status_counts(
    cur: Any,
) -> dict[str, int]:
    cur.execute(
        """
        SELECT
            primary_status,
            COUNT(*)::BIGINT AS case_count
        FROM tmp_recon_case
        WHERE NOT is_deferred
        GROUP BY primary_status
        ORDER BY primary_status
        """
    )

    return {
        row["primary_status"]: int(
            row["case_count"]
        )
        for row in cur.fetchall()
    }


def _persist_results(
    cur: Any,
    run_id: int,
    reconciliation_run_id: int,
) -> int:
    cur.execute(
        """
        INSERT INTO recon.reconciliation_result (
            reconciliation_run_id,
            run_id,
            transaction_id,
            settlement_id,
            primary_status,
            value_at_risk
        )
        SELECT
            %s,
            %s,
            transaction_id,
            settlement_id,
            primary_status,
            value_at_risk
        FROM tmp_recon_case
        WHERE NOT is_deferred
        ORDER BY case_key
        """,
        (
            reconciliation_run_id,
            run_id,
        ),
    )

    inserted = cur.rowcount

    cur.execute(
        """
        CREATE TEMP TABLE tmp_recon_result_map
        ON COMMIT DROP
        AS
        SELECT
            c.case_key,
            c.case_kind,
            c.transaction_id,
            c.settlement_id,
            r.reconciliation_id
        FROM tmp_recon_case c
        JOIN recon.reconciliation_result r
          ON r.run_id = %s
         AND (
                (
                    c.case_kind = 'TRANSACTION'
                    AND r.transaction_id =
                        c.transaction_id
                )
                OR
                (
                    c.case_kind <> 'TRANSACTION'
                    AND r.transaction_id IS NULL
                    AND r.settlement_id =
                        c.settlement_id
                )
             )
        WHERE NOT c.is_deferred
        """,
        (run_id,),
    )

    cur.execute(
        """
        CREATE UNIQUE INDEX
            tmp_recon_result_map_case_idx
        ON tmp_recon_result_map(case_key)
        """
    )

    cur.execute(
        """
        SELECT
            COUNT(*)::BIGINT AS mapped_count,
            COUNT(DISTINCT reconciliation_id)::BIGINT
                AS distinct_result_count
        FROM tmp_recon_result_map
        """
    )

    row = cur.fetchone()

    mapped_count = int(
        row["mapped_count"]
    )
    distinct_result_count = int(
        row["distinct_result_count"]
    )

    if (
        mapped_count != inserted
        or distinct_result_count != inserted
    ):
        raise RuntimeError(
            "reconciliation result mapping failure: "
            f"inserted={inserted}, "
            f"mapped={mapped_count}, "
            f"distinct={distinct_result_count}"
        )

    return inserted


def _persist_participants(
    cur: Any,
    run_id: int,
) -> int:
    """
    Persist physical participants using separate equality joins.

    IMPORTANT:
    Do not combine these paths with OR predicates. The previous
    combined settlement join caused PostgreSQL to choose an
    extremely expensive plan on the full Scenario A population.
    """

    total = 0

    # ------------------------------------------------------------
    # 1. Transaction physical rows for transaction-anchored cases.
    # ------------------------------------------------------------
    cur.execute(
        """
        INSERT INTO recon.reconciliation_participant (
            reconciliation_id,
            feed_type,
            working_row_id,
            business_id
        )
        SELECT
            m.reconciliation_id,
            'transaction',
            t.txn_row_id,
            t.transaction_id
        FROM tmp_recon_result_map m
        JOIN silver.transaction_working t
          ON t.transaction_id = m.transaction_id
        WHERE
            m.case_kind = 'TRANSACTION'
            AND t.run_id = %s
        """,
        (run_id,),
    )

    total += int(cur.rowcount)

    # ------------------------------------------------------------
    # 2. Settlement rows linked to real transaction cases.
    #    Direct equality join on transaction_id.
    # ------------------------------------------------------------
    cur.execute(
        """
        INSERT INTO recon.reconciliation_participant (
            reconciliation_id,
            feed_type,
            working_row_id,
            business_id
        )
        SELECT
            m.reconciliation_id,
            'settlement',
            s.stl_row_id,
            s.settlement_id
        FROM tmp_recon_result_map m
        JOIN silver.settlement_working s
          ON s.transaction_id = m.transaction_id
        WHERE
            m.case_kind = 'TRANSACTION'
            AND s.run_id = %s
        """,
        (run_id,),
    )

    total += int(cur.rowcount)

    # ------------------------------------------------------------
    # 3. Malformed-reference synthetic settlement cases.
    #    Kept separate so this small path cannot poison the main
    #    transaction-linked join plan.
    # ------------------------------------------------------------
    cur.execute(
        """
        INSERT INTO recon.reconciliation_participant (
            reconciliation_id,
            feed_type,
            working_row_id,
            business_id
        )
        SELECT
            m.reconciliation_id,
            'settlement',
            s.stl_row_id,
            s.settlement_id
        FROM tmp_recon_result_map m
        JOIN silver.settlement_working s
          ON m.case_key =
             'INVALID:' ||
             COALESCE(
                 s.transaction_id,
                 '<NULL>'
             )
        WHERE
            m.case_kind = 'INVALID_REFERENCE'
            AND s.run_id = %s
        """,
        (run_id,),
    )

    total += int(cur.rowcount)

    # ------------------------------------------------------------
    # 4. Valid-looking but unresolved settlement references.
    # ------------------------------------------------------------
    cur.execute(
        """
        INSERT INTO recon.reconciliation_participant (
            reconciliation_id,
            feed_type,
            working_row_id,
            business_id
        )
        SELECT
            m.reconciliation_id,
            'settlement',
            s.stl_row_id,
            s.settlement_id
        FROM tmp_recon_result_map m
        JOIN silver.settlement_working s
          ON m.case_key =
             'ORPHAN:' ||
             s.transaction_id
        WHERE
            m.case_kind = 'ORPHAN_SETTLEMENT'
            AND s.run_id = %s
        """,
        (run_id,),
    )

    total += int(cur.rowcount)

    return total

def _persist_exceptions(
    cur: Any,
    run_id: int,
    cfg: ReconConfig,
) -> int:
    condition_columns = {
        "DUPLICATE_TRANSACTION":
            "has_duplicate_transaction",
        "DUPLICATE_SETTLEMENT":
            "has_duplicate_settlement",
        "AMOUNT_MISMATCH":
            "has_amount_mismatch",
        "LATE_SETTLEMENT":
            "has_late_settlement",
        "SETTLEMENT_FAILED":
            "has_settlement_failed",
        "PENDING_BEYOND_SLA":
            "has_pending_beyond_sla",
        "MISSING_SETTLEMENT":
            "has_missing_settlement",
        "INVALID_REFERENCE":
            "has_invalid_reference",
        "ORPHAN_SETTLEMENT":
            "has_orphan_settlement",
    }

    total = 0

    for status in EXPECTED_EXCEPTION_STATUSES:
        condition_column = condition_columns[
            status
        ]

        sql = f"""
            INSERT INTO recon.reconciliation_exception (
                reconciliation_id,
                run_id,
                exception_type,
                severity_snapshot,
                detail
            )
            SELECT
                m.reconciliation_id,
                %s,
                %s,
                %s,
                %s
            FROM tmp_recon_case c
            JOIN tmp_recon_result_map m
              ON m.case_key = c.case_key
            WHERE
                NOT c.is_deferred
                AND c.{condition_column}
        """

        cur.execute(
            sql,
            (
                run_id,
                status,
                cfg.severity[status],
                (
                    "Detected by deterministic "
                    "reconciliation engine: "
                    + status
                ),
            ),
        )

        total += int(cur.rowcount)

    return total


def _persist_exception_bridge(
    cur: Any,
    run_id: int,
) -> int:
    """
    Bridge each exception condition to the physical rows
    that support it.

    Duplicate transaction -> transaction rows
    Duplicate settlement  -> settlement rows
    Missing settlement     -> transaction rows
    Invalid/orphan         -> settlement rows
    Other business checks  -> both sides
    """

    cur.execute(
        """
        INSERT INTO
            recon.reconciliation_exception_participant (
                recon_exception_id,
                participant_id
            )
        SELECT
            e.recon_exception_id,
            p.participant_id
        FROM recon.reconciliation_exception e
        JOIN recon.reconciliation_participant p
          ON p.reconciliation_id =
             e.reconciliation_id
        WHERE
            e.run_id = %s
            AND (
                (
                    e.exception_type =
                        'DUPLICATE_TRANSACTION'
                    AND p.feed_type =
                        'transaction'
                )
                OR
                (
                    e.exception_type =
                        'DUPLICATE_SETTLEMENT'
                    AND p.feed_type =
                        'settlement'
                )
                OR
                (
                    e.exception_type =
                        'MISSING_SETTLEMENT'
                    AND p.feed_type =
                        'transaction'
                )
                OR
                (
                    e.exception_type IN (
                        'INVALID_REFERENCE',
                        'ORPHAN_SETTLEMENT'
                    )
                    AND p.feed_type =
                        'settlement'
                )
                OR
                (
                    e.exception_type IN (
                        'AMOUNT_MISMATCH',
                        'LATE_SETTLEMENT',
                        'SETTLEMENT_FAILED',
                        'PENDING_BEYOND_SLA'
                    )
                )
            )
        """,
        (run_id,),
    )

    return int(cur.rowcount)


def _assert_persisted_invariants(
    cur: Any,
    run_id: int,
    expected_evaluated_count: int,
    expected_exception_case_count: int,
) -> None:
    cur.execute(
        """
        SELECT COUNT(*)::BIGINT AS result_count
        FROM recon.reconciliation_result
        WHERE run_id = %s
        """,
        (run_id,),
    )

    result_count = int(
        cur.fetchone()["result_count"]
    )

    if result_count != expected_evaluated_count:
        raise RuntimeError(
            "reconciliation result-count invariant "
            f"failed: expected="
            f"{expected_evaluated_count}, "
            f"actual={result_count}"
        )

    cur.execute(
        """
        SELECT COUNT(*)::BIGINT AS bad_count
        FROM recon.reconciliation_result r
        LEFT JOIN (
            SELECT
                reconciliation_id,
                COUNT(*)::BIGINT AS exception_rows,
                BOOL_OR(
                    exception_type =
                        primary_status_check
                ) AS includes_primary
            FROM (
                SELECT
                    e.reconciliation_id,
                    e.exception_type,
                    r2.primary_status
                        AS primary_status_check
                FROM recon.reconciliation_exception e
                JOIN recon.reconciliation_result r2
                  ON r2.reconciliation_id =
                     e.reconciliation_id
                WHERE e.run_id = %s
            ) x
            GROUP BY reconciliation_id
        ) e
          ON e.reconciliation_id =
             r.reconciliation_id
        WHERE
            r.run_id = %s
            AND (
                (
                    r.primary_status = 'MATCHED'
                    AND COALESCE(
                        e.exception_rows,
                        0
                    ) <> 0
                )
                OR
                (
                    r.primary_status <> 'MATCHED'
                    AND (
                        COALESCE(
                            e.exception_rows,
                            0
                        ) = 0
                        OR NOT COALESCE(
                            e.includes_primary,
                            FALSE
                        )
                    )
                )
            )
        """,
        (
            run_id,
            run_id,
        ),
    )

    bad_case_exception_count = int(
        cur.fetchone()["bad_count"]
    )

    if bad_case_exception_count != 0:
        raise RuntimeError(
            "case/exception invariant failed: "
            f"{bad_case_exception_count} bad cases"
        )

    cur.execute(
        """
        SELECT COUNT(*)::BIGINT AS bad_count
        FROM recon.reconciliation_result r
        LEFT JOIN recon.reconciliation_participant p
          ON p.reconciliation_id =
             r.reconciliation_id
        WHERE r.run_id = %s
        GROUP BY r.reconciliation_id
        HAVING COUNT(p.participant_id) = 0
        LIMIT 1
        """,
        (run_id,),
    )

    if cur.fetchone() is not None:
        raise RuntimeError(
            "participant invariant failed: "
            "at least one reconciliation case "
            "has no physical participant"
        )

    cur.execute(
        """
        SELECT COUNT(*)::BIGINT AS bad_count
        FROM recon.reconciliation_exception e
        JOIN recon.reconciliation_result r
          ON r.reconciliation_id =
             e.reconciliation_id
        WHERE
            e.run_id = %s
            AND e.run_id <> r.run_id
        """,
        (run_id,),
    )

    cross_run_exception_count = int(
        cur.fetchone()["bad_count"]
    )

    if cross_run_exception_count != 0:
        raise RuntimeError(
            "cross-run reconciliation exception "
            f"mismatch: {cross_run_exception_count}"
        )

    cur.execute(
        """
        SELECT COUNT(*)::BIGINT AS bad_count
        FROM
            recon.reconciliation_exception_participant ep
        JOIN recon.reconciliation_exception e
          ON e.recon_exception_id =
             ep.recon_exception_id
        JOIN recon.reconciliation_participant p
          ON p.participant_id =
             ep.participant_id
        JOIN recon.reconciliation_result r
          ON r.reconciliation_id =
             e.reconciliation_id
        WHERE
            r.run_id = %s
            AND p.reconciliation_id <>
                e.reconciliation_id
        """,
        (run_id,),
    )

    bad_bridge_count = int(
        cur.fetchone()["bad_count"]
    )

    if bad_bridge_count != 0:
        raise RuntimeError(
            "exception/participant bridge invariant "
            f"failed: {bad_bridge_count}"
        )

    cur.execute(
        """
        SELECT COUNT(*)::BIGINT AS exception_case_count
        FROM recon.reconciliation_result
        WHERE
            run_id = %s
            AND primary_status <> 'MATCHED'
        """,
        (run_id,),
    )

    actual_exception_case_count = int(
        cur.fetchone()[
            "exception_case_count"
        ]
    )

    if (
        actual_exception_case_count
        != expected_exception_case_count
    ):
        raise RuntimeError(
            "exception-case invariant failed: "
            f"expected={expected_exception_case_count}, "
            f"actual={actual_exception_case_count}"
        )


def _finish_reconciliation_run(
    cur: Any,
    reconciliation_run_id: int,
    counts: dict[str, int],
) -> None:
    cur.execute(
        """
        UPDATE recon.reconciliation_run
        SET
            eligible_count = %s,
            evaluated_count = %s,
            deferred_within_sla_count = %s,
            matched_count = %s,
            exception_count = %s,
            status = 'SUCCESS',
            executed_at = now()
        WHERE reconciliation_run_id = %s
        """,
        (
            counts["eligible_count"],
            counts["evaluated_count"],
            counts["deferred_count"],
            counts["matched_count"],
            counts["exception_count"],
            reconciliation_run_id,
        ),
    )


def execute_reconciliation_stage(
    run_id: int,
    recon_config_path: str | Path =
        DEFAULT_RECON_CONFIG,
    fail_after_step: str | None = None,
) -> dict[str, Any]:
    """
    Execute reconciliation atomically for one pipeline run.

    Supported forced-failure checkpoints exist only for
    acceptance testing:
        classifier
        results
        participants
        exceptions
        bridge

    A failed same-run retry rolls the whole transaction
    back, including the initial delete of prior outputs.
    """

    cfg = load_recon_config(
        recon_config_path
    )

    conn = psycopg2.connect(DB_DSN)
    conn.autocommit = False

    try:
        with conn.cursor(
            cursor_factory=
                psycopg2.extras.RealDictCursor
        ) as cur:
            _set_recon_role(cur)

            # Safety guard: no individual reconciliation statement
            # is allowed to run indefinitely.
            cur.execute(
                "SET LOCAL statement_timeout = '5min'"
            )

            context = _load_run_context(
                cur,
                run_id,
            )

            _validate_run_context(
                context,
                cfg,
            )

            (
                transaction_rows,
                settlement_rows,
            ) = _validate_working_feeds(
                cur,
                run_id,
            )

            _clear_prior_run_output(
                cur,
                run_id,
            )

            reconciliation_run_id = (
                _create_reconciliation_run(
                    cur,
                    run_id,
                )
            )

            counts = _create_case_work_table(
                cur,
                run_id,
                cfg,
            )

            _assert_case_invariants(cur)

            if fail_after_step == "classifier":
                raise RuntimeError(
                    "FORCED_RECON_ROLLBACK_TEST "
                    "after classifier"
                )

            status_counts = (
                _case_status_counts(cur)
            )

            result_rows = _persist_results(
                cur,
                run_id,
                reconciliation_run_id,
            )

            if fail_after_step == "results":
                raise RuntimeError(
                    "FORCED_RECON_ROLLBACK_TEST "
                    "after results"
                )

            participant_rows = (
                _persist_participants(
                    cur,
                    run_id,
                )
            )

            if fail_after_step == "participants":
                raise RuntimeError(
                    "FORCED_RECON_ROLLBACK_TEST "
                    "after participants"
                )

            exception_rows = (
                _persist_exceptions(
                    cur,
                    run_id,
                    cfg,
                )
            )

            if fail_after_step == "exceptions":
                raise RuntimeError(
                    "FORCED_RECON_ROLLBACK_TEST "
                    "after exceptions"
                )

            bridge_rows = (
                _persist_exception_bridge(
                    cur,
                    run_id,
                )
            )

            if fail_after_step == "bridge":
                raise RuntimeError(
                    "FORCED_RECON_ROLLBACK_TEST "
                    "after bridge"
                )

            _assert_persisted_invariants(
                cur,
                run_id,
                counts["evaluated_count"],
                counts["exception_count"],
            )

            _finish_reconciliation_run(
                cur,
                reconciliation_run_id,
                counts,
            )

            metrics = {
                "run_id": run_id,
                "reconciliation_run_id":
                    reconciliation_run_id,
                "transaction_rows":
                    transaction_rows,
                "settlement_rows":
                    settlement_rows,
                "eligible_count":
                    counts["eligible_count"],
                "evaluated_count":
                    counts["evaluated_count"],
                "deferred_count":
                    counts["deferred_count"],
                "matched_count":
                    counts["matched_count"],
                "exception_case_count":
                    counts["exception_count"],
                "result_rows":
                    result_rows,
                "participant_rows":
                    participant_rows,
                "exception_rows":
                    exception_rows,
                "bridge_rows":
                    bridge_rows,
                "status_counts":
                    status_counts,
                "rows_in":
                    transaction_rows
                    + settlement_rows,
                "rows_out":
                    result_rows,
                "rows_rejected": 0,
            }

        conn.commit()

        return metrics

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()
