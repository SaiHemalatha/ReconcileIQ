"""
ReconcileIQ — Phase 10 Data Quality Engine.

Locked contracts:
- consumes only run-scoped Silver working feeds;
- resolves active rules through the run's config_version;
- executes under SET ROLE reconcileiq_dq;
- never reads hidden anomaly ground truth;
- same-run retry is atomic delete-and-rebuild;
- DQ + early-warning results commit as one transaction.
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Callable

import psycopg2
import yaml
from psycopg2.extras import RealDictCursor


logger = logging.getLogger(__name__)

DB_DSN = os.getenv(
    "RECONCILEIQ_DB_DSN",
    "dbname=reconcileiq user=hema",
)

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DQ_CONFIG = REPO_ROOT / "config" / "dq_config.yaml"


@dataclass(frozen=True)
class RuleSpec:
    """
    Trusted implementation contract for one registry rule.

    feed_type:
        transaction | settlement

    evaluated_sql:
        returns exactly one COUNT(*) value.

    failures_sql:
        returns:
            working_row_id
            business_id
            detected_value
    """

    feed_type: str
    evaluated_sql: str
    evaluated_params: Callable[[int, dict], tuple]
    failures_sql: str
    failure_params: Callable[[int, dict], tuple]


def load_dq_config(
    path: str | Path = DEFAULT_DQ_CONFIG,
) -> dict:
    """Load and statically validate Phase 10 runtime configuration."""

    path = Path(path)

    with path.open("r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    if not isinstance(cfg, dict):
        raise ValueError("DQ config must be a YAML mapping")

    for key in (
        "version",
        "transaction",
        "settlement",
        "early_warning",
    ):
        if key not in cfg:
            raise ValueError(
                f"DQ config missing required key: {key}"
            )

    txn = cfg["transaction"]
    for key in (
        "id_regex",
        "allowed_types",
        "currency",
    ):
        if key not in txn:
            raise ValueError(
                f"DQ transaction config missing: {key}"
            )

    stl = cfg["settlement"]
    for key in (
        "id_regex",
        "transaction_ref_regex",
        "allowed_statuses",
        "currency",
    ):
        if key not in stl:
            raise ValueError(
                f"DQ settlement config missing: {key}"
            )

    ew = cfg["early_warning"]
    for key in (
        "history_window",
        "minimum_history",
        "stddev_multiplier",
        "flagged_severity",
        "metrics",
    ):
        if key not in ew:
            raise ValueError(
                f"DQ early_warning config missing: {key}"
            )

    history_window = int(ew["history_window"])
    minimum_history = int(ew["minimum_history"])

    if history_window <= 0:
        raise ValueError(
            "early_warning.history_window must be > 0"
        )

    if minimum_history <= 0:
        raise ValueError(
            "early_warning.minimum_history must be > 0"
        )

    if minimum_history > history_window:
        raise ValueError(
            "early_warning.minimum_history cannot exceed history_window"
        )

    return cfg


# ---------------------------------------------------------------------------
# Parameter builders shared by trusted rule implementations.
# ---------------------------------------------------------------------------

def _run_only(
    run_id: int,
    _cfg: dict,
) -> tuple:
    return (run_id,)


def _run_twice(
    run_id: int,
    _cfg: dict,
) -> tuple:
    return (run_id, run_id)


def _txn_format(
    run_id: int,
    cfg: dict,
) -> tuple:
    return (
        run_id,
        cfg["transaction"]["id_regex"],
    )


def _settlement_format(
    run_id: int,
    cfg: dict,
) -> tuple:
    return (
        run_id,
        cfg["settlement"]["id_regex"],
    )


def _txn_domain(
    run_id: int,
    cfg: dict,
) -> tuple:
    return (
        run_id,
        list(cfg["transaction"]["allowed_types"]),
        cfg["transaction"]["currency"],
    )


def _settlement_domain(
    run_id: int,
    cfg: dict,
) -> tuple:
    return (
        run_id,
        list(cfg["settlement"]["allowed_statuses"]),
        cfg["settlement"]["currency"],
    )


def _ref_format(
    run_id: int,
    cfg: dict,
) -> tuple:
    return (
        run_id,
        cfg["settlement"]["transaction_ref_regex"],
    )


def _ref_exists_eval(
    run_id: int,
    cfg: dict,
) -> tuple:
    return (
        run_id,
        cfg["settlement"]["transaction_ref_regex"],
    )


def _ref_exists_fail(
    run_id: int,
    cfg: dict,
) -> tuple:
    return (
        run_id,
        cfg["settlement"]["transaction_ref_regex"],
        run_id,
    )


# Trusted rule implementations will be populated in the next two steps.
RULE_SPECS: dict[str, RuleSpec] = {}


# ===========================================================================
# Trusted transaction-side rule implementations
# ===========================================================================

RULE_SPECS.update({

    "txn_id_unique": RuleSpec(
        feed_type="transaction",

        evaluated_sql="""
            SELECT COUNT(*)
            FROM silver.transaction_working
            WHERE run_id = %s
        """,

        evaluated_params=_run_only,

        failures_sql="""
            SELECT
                t.txn_row_id AS working_row_id,
                t.transaction_id AS business_id,
                'duplicate transaction_id: ' || t.transaction_id
                    AS detected_value
            FROM silver.transaction_working t
            JOIN (
                SELECT transaction_id
                FROM silver.transaction_working
                WHERE run_id = %s
                  AND transaction_id IS NOT NULL
                GROUP BY transaction_id
                HAVING COUNT(*) > 1
            ) d
              ON d.transaction_id = t.transaction_id
            WHERE t.run_id = %s
        """,

        failure_params=_run_twice,
    ),


    "txn_required_fields": RuleSpec(
        feed_type="transaction",

        evaluated_sql="""
            SELECT COUNT(*)
            FROM silver.transaction_working
            WHERE run_id = %s
        """,

        evaluated_params=_run_only,

        failures_sql="""
            SELECT
                txn_row_id AS working_row_id,
                transaction_id AS business_id,
                concat_ws(
                    ', ',
                    CASE
                        WHEN transaction_id IS NULL
                        THEN 'missing transaction_id'
                    END,
                    CASE
                        WHEN transaction_datetime IS NULL
                        THEN 'missing transaction_datetime'
                    END,
                    CASE
                        WHEN transaction_date IS NULL
                        THEN 'missing transaction_date'
                    END,
                    CASE
                        WHEN txn_type IS NULL
                        THEN 'missing txn_type'
                    END,
                    CASE
                        WHEN amount IS NULL
                        THEN 'missing amount'
                    END,
                    CASE
                        WHEN currency IS NULL
                        THEN 'missing currency'
                    END
                ) AS detected_value
            FROM silver.transaction_working
            WHERE run_id = %s
              AND (
                    transaction_id IS NULL
                 OR transaction_datetime IS NULL
                 OR transaction_date IS NULL
                 OR txn_type IS NULL
                 OR amount IS NULL
                 OR currency IS NULL
              )
        """,

        failure_params=_run_only,
    ),


    "txn_id_format": RuleSpec(
        feed_type="transaction",

        evaluated_sql="""
            SELECT COUNT(*)
            FROM silver.transaction_working
            WHERE run_id = %s
              AND transaction_id IS NOT NULL
        """,

        evaluated_params=_run_only,

        failures_sql="""
            SELECT
                txn_row_id AS working_row_id,
                transaction_id AS business_id,
                'malformed transaction_id: ' || transaction_id
                    AS detected_value
            FROM silver.transaction_working
            WHERE run_id = %s
              AND transaction_id IS NOT NULL
              AND transaction_id !~ %s
        """,

        failure_params=_txn_format,
    ),


    "txn_domain": RuleSpec(
        feed_type="transaction",

        evaluated_sql="""
            SELECT COUNT(*)
            FROM silver.transaction_working
            WHERE run_id = %s
        """,

        evaluated_params=_run_only,

        failures_sql="""
            SELECT
                txn_row_id AS working_row_id,
                transaction_id AS business_id,
                concat(
                    'invalid transaction domain: txn_type=',
                    coalesce(txn_type, '<NULL>'),
                    ' currency=',
                    coalesce(currency, '<NULL>')
                ) AS detected_value
            FROM silver.transaction_working
            WHERE run_id = %s
              AND (
                    (
                        txn_type IS NOT NULL
                        AND NOT (txn_type = ANY(%s))
                    )
                 OR (
                        currency IS NOT NULL
                        AND currency <> %s
                    )
              )
        """,

        failure_params=_txn_domain,
    ),


    "txn_amount_domain": RuleSpec(
        feed_type="transaction",

        evaluated_sql="""
            SELECT COUNT(*)
            FROM silver.transaction_working
            WHERE run_id = %s
              AND amount IS NOT NULL
        """,

        evaluated_params=_run_only,

        failures_sql="""
            SELECT
                txn_row_id AS working_row_id,
                transaction_id AS business_id,
                'negative transaction amount: ' || amount::text
                    AS detected_value
            FROM silver.transaction_working
            WHERE run_id = %s
              AND amount IS NOT NULL
              AND amount < 0
        """,

        failure_params=_run_only,
    ),

})


# ===========================================================================
# Trusted settlement-side rule implementations
# ===========================================================================

RULE_SPECS.update({

    "settlement_id_unique": RuleSpec(
        feed_type="settlement",

        evaluated_sql="""
            SELECT COUNT(*)
            FROM silver.settlement_working
            WHERE run_id = %s
        """,

        evaluated_params=_run_only,

        failures_sql="""
            SELECT
                s.stl_row_id AS working_row_id,
                s.settlement_id AS business_id,
                'duplicate settlement_id: ' || s.settlement_id
                    AS detected_value
            FROM silver.settlement_working s
            JOIN (
                SELECT settlement_id
                FROM silver.settlement_working
                WHERE run_id = %s
                  AND settlement_id IS NOT NULL
                GROUP BY settlement_id
                HAVING COUNT(*) > 1
            ) d
              ON d.settlement_id = s.settlement_id
            WHERE s.run_id = %s
        """,

        failure_params=_run_twice,
    ),


    "settlement_required_fields": RuleSpec(
        feed_type="settlement",

        evaluated_sql="""
            SELECT COUNT(*)
            FROM silver.settlement_working
            WHERE run_id = %s
        """,

        evaluated_params=_run_only,

        failures_sql="""
            SELECT
                stl_row_id AS working_row_id,
                settlement_id AS business_id,
                concat_ws(
                    ', ',
                    CASE
                        WHEN settlement_id IS NULL
                        THEN 'missing settlement_id'
                    END,
                    CASE
                        WHEN transaction_id IS NULL
                        THEN 'missing transaction_id'
                    END,
                    CASE
                        WHEN original_amount IS NULL
                        THEN 'missing original_amount'
                    END,
                    CASE
                        WHEN settled_amount IS NULL
                        THEN 'missing settled_amount'
                    END,
                    CASE
                        WHEN settlement_status IS NULL
                        THEN 'missing settlement_status'
                    END,
                    CASE
                        WHEN settlement_currency IS NULL
                        THEN 'missing settlement_currency'
                    END,
                    CASE
                        WHEN settlement_status = 'SETTLED'
                         AND settlement_datetime IS NULL
                        THEN 'SETTLED missing settlement_datetime'
                    END,
                    CASE
                        WHEN settlement_status = 'SETTLED'
                         AND settlement_date IS NULL
                        THEN 'SETTLED missing settlement_date'
                    END
                ) AS detected_value
            FROM silver.settlement_working
            WHERE run_id = %s
              AND (
                    settlement_id IS NULL
                 OR transaction_id IS NULL
                 OR original_amount IS NULL
                 OR settled_amount IS NULL
                 OR settlement_status IS NULL
                 OR settlement_currency IS NULL
                 OR (
                        settlement_status = 'SETTLED'
                    AND (
                           settlement_datetime IS NULL
                        OR settlement_date IS NULL
                    )
                 )
              )
        """,

        failure_params=_run_only,
    ),


    "settlement_id_format": RuleSpec(
        feed_type="settlement",

        evaluated_sql="""
            SELECT COUNT(*)
            FROM silver.settlement_working
            WHERE run_id = %s
              AND settlement_id IS NOT NULL
        """,

        evaluated_params=_run_only,

        failures_sql="""
            SELECT
                stl_row_id AS working_row_id,
                settlement_id AS business_id,
                'malformed settlement_id: ' || settlement_id
                    AS detected_value
            FROM silver.settlement_working
            WHERE run_id = %s
              AND settlement_id IS NOT NULL
              AND settlement_id !~ %s
        """,

        failure_params=_settlement_format,
    ),


    "settlement_domain": RuleSpec(
        feed_type="settlement",

        evaluated_sql="""
            SELECT COUNT(*)
            FROM silver.settlement_working
            WHERE run_id = %s
        """,

        evaluated_params=_run_only,

        failures_sql="""
            SELECT
                stl_row_id AS working_row_id,
                settlement_id AS business_id,
                concat(
                    'invalid settlement domain: status=',
                    coalesce(settlement_status, '<NULL>'),
                    ' currency=',
                    coalesce(settlement_currency, '<NULL>')
                ) AS detected_value
            FROM silver.settlement_working
            WHERE run_id = %s
              AND (
                    (
                        settlement_status IS NOT NULL
                        AND NOT (settlement_status = ANY(%s))
                    )
                 OR (
                        settlement_currency IS NOT NULL
                        AND settlement_currency <> %s
                    )
              )
        """,

        failure_params=_settlement_domain,
    ),


    "settlement_amount_domain": RuleSpec(
        feed_type="settlement",

        evaluated_sql="""
            SELECT COUNT(*)
            FROM silver.settlement_working
            WHERE run_id = %s
              AND original_amount IS NOT NULL
              AND settled_amount IS NOT NULL
        """,

        evaluated_params=_run_only,

        failures_sql="""
            SELECT
                stl_row_id AS working_row_id,
                settlement_id AS business_id,
                concat(
                    'negative settlement amount: original=',
                    coalesce(original_amount::text, '<NULL>'),
                    ' settled=',
                    coalesce(settled_amount::text, '<NULL>')
                ) AS detected_value
            FROM silver.settlement_working
            WHERE run_id = %s
              AND (
                    (
                        original_amount IS NOT NULL
                        AND original_amount < 0
                    )
                 OR (
                        settled_amount IS NOT NULL
                        AND settled_amount < 0
                    )
              )
        """,

        failure_params=_run_only,
    ),


    "settlement_txn_ref_format": RuleSpec(
        feed_type="settlement",

        evaluated_sql="""
            SELECT COUNT(*)
            FROM silver.settlement_working
            WHERE run_id = %s
              AND transaction_id IS NOT NULL
        """,

        evaluated_params=_run_only,

        failures_sql="""
            SELECT
                stl_row_id AS working_row_id,
                settlement_id AS business_id,
                'malformed transaction reference: ' || transaction_id
                    AS detected_value
            FROM silver.settlement_working
            WHERE run_id = %s
              AND transaction_id IS NOT NULL
              AND transaction_id !~ %s
        """,

        failure_params=_ref_format,
    ),


    "settlement_txn_ref_exists": RuleSpec(
        feed_type="settlement",

        # IMPORTANT:
        # Only structurally valid references are evaluated here.
        # Malformed references belong exclusively to the format rule.
        evaluated_sql="""
            SELECT COUNT(*)
            FROM silver.settlement_working
            WHERE run_id = %s
              AND transaction_id IS NOT NULL
              AND transaction_id ~ %s
        """,

        evaluated_params=_ref_exists_eval,

        failures_sql="""
            SELECT
                s.stl_row_id AS working_row_id,
                s.settlement_id AS business_id,
                'unresolved transaction reference: ' || s.transaction_id
                    AS detected_value
            FROM silver.settlement_working s
            WHERE s.run_id = %s
              AND s.transaction_id IS NOT NULL
              AND s.transaction_id ~ %s
              AND NOT EXISTS (
                    SELECT 1
                    FROM silver.transaction_working t
                    WHERE t.run_id = %s
                      AND t.transaction_id = s.transaction_id
              )
        """,

        failure_params=_ref_exists_fail,
    ),

})


# ===========================================================================
# DQ execution core
# ===========================================================================

def _set_dq_role(cur) -> None:
    """
    Enforce the production DQ security boundary on the database session.
    """
    cur.execute("SET ROLE reconcileiq_dq")

    cur.execute("SELECT current_role AS role_name")
    role_name = cur.fetchone()["role_name"]

    if role_name != "reconcileiq_dq":
        raise RuntimeError(
            "DQ security boundary failed: "
            f"expected reconcileiq_dq, got {role_name}"
        )


def _load_run_context(
    cur,
    run_id: int,
) -> dict:
    """
    Resolve the existing pipeline run and immutable config version.
    """
    cur.execute(
        """
        SELECT
            pr.run_id,
            pr.business_date,
            pr.config_snapshot_id,
            cs.config_version
        FROM meta.pipeline_run pr
        JOIN meta.config_snapshot cs
          ON cs.config_snapshot_id = pr.config_snapshot_id
        WHERE pr.run_id = %s
        """,
        (run_id,),
    )

    row = cur.fetchone()

    if row is None:
        raise ValueError(
            f"pipeline run_id={run_id} does not exist"
        )

    return dict(row)


def _working_counts(
    cur,
    run_id: int,
) -> tuple[int, int]:
    """
    Confirm that Phase 9 working feeds exist for this exact run.
    """
    cur.execute(
        """
        SELECT
            (
                SELECT COUNT(*)
                FROM silver.transaction_working
                WHERE run_id = %s
            ) AS txn_count,
            (
                SELECT COUNT(*)
                FROM silver.settlement_working
                WHERE run_id = %s
            ) AS stl_count
        """,
        (run_id, run_id),
    )

    row = cur.fetchone()

    return (
        int(row["txn_count"]),
        int(row["stl_count"]),
    )


def _load_active_rules(
    cur,
    config_version: str,
) -> list[dict]:
    """
    Load only the active registry rules belonging to the run's
    immutable config version.

    Fail closed if:
    - no active rules exist;
    - an active rule has no trusted implementation;
    - a strict rule has no explicit threshold.
    """
    cur.execute(
        """
        SELECT
            rule_sk,
            rule_key,
            rule_name,
            target_dataset,
            target_column,
            dimension,
            severity,
            threshold
        FROM dq.data_quality_rule
        WHERE config_version = %s
          AND is_active = TRUE
        ORDER BY rule_key
        """,
        (config_version,),
    )

    rules = [
        dict(row)
        for row in cur.fetchall()
    ]

    if not rules:
        raise RuntimeError(
            "No active DQ rules found for "
            f"config_version={config_version}"
        )

    unknown_rules = sorted(
        rule["rule_key"]
        for rule in rules
        if rule["rule_key"] not in RULE_SPECS
    )

    if unknown_rules:
        raise RuntimeError(
            "Active registry rules have no trusted handler: "
            + ", ".join(unknown_rules)
        )

    missing_thresholds = sorted(
        rule["rule_key"]
        for rule in rules
        if rule["threshold"] is None
    )

    if missing_thresholds:
        raise RuntimeError(
            "Active DQ rules require explicit thresholds: "
            + ", ".join(missing_thresholds)
        )

    return rules


def _clear_prior_run_output(
    cur,
    run_id: int,
) -> None:
    """
    Same-run retry contract.

    Delete prior DQ output inside the SAME transaction that rebuilds it.
    If anything later fails, rollback restores the prior successful output.
    """

    # Child rows first because exception.result_id references result.
    cur.execute(
        """
        DELETE FROM dq.data_quality_exception
        WHERE run_id = %s
        """,
        (run_id,),
    )

    cur.execute(
        """
        DELETE FROM dq.data_quality_result
        WHERE run_id = %s
        """,
        (run_id,),
    )

    # Early-warning output is also rebuilt atomically for the run.
    cur.execute(
        """
        DELETE FROM dq.early_warning_result
        WHERE run_id = %s
        """,
        (run_id,),
    )


def _execute_one_rule(
    cur,
    run_id: int,
    cfg: dict,
    rule: dict,
) -> dict:
    """
    Execute one trusted registry rule entirely in PostgreSQL.

    Exception insertion is set-based: Python never loops over the
    million-row working feeds.
    """
    rule_key = rule["rule_key"]
    spec = RULE_SPECS[rule_key]

    # ---------------------------------------------------------------
    # 1. Determine evaluated population.
    # ---------------------------------------------------------------
    cur.execute(
        spec.evaluated_sql,
        spec.evaluated_params(
            run_id,
            cfg,
        ),
    )

    evaluated_row = cur.fetchone()
    records_evaluated = int(
        next(iter(evaluated_row.values()))
    )

    # ---------------------------------------------------------------
    # 2. Create result header.
    #    Failure values are updated after set-based exception insert.
    # ---------------------------------------------------------------
    cur.execute(
        """
        INSERT INTO dq.data_quality_result (
            run_id,
            rule_sk,
            records_evaluated,
            records_failed,
            failure_rate,
            pass_fail
        )
        VALUES (
            %s,
            %s,
            %s,
            0,
            0,
            TRUE
        )
        RETURNING result_id
        """,
        (
            run_id,
            rule["rule_sk"],
            records_evaluated,
        ),
    )

    result_id = int(
        cur.fetchone()["result_id"]
    )

    # ---------------------------------------------------------------
    # 3. Insert all failing physical rows in one SQL operation.
    #
    # failures_sql is NOT user-controlled SQL. It comes only from the
    # vetted in-code RULE_SPECS registry.
    # ---------------------------------------------------------------
    insert_exceptions_sql = f"""
        INSERT INTO dq.data_quality_exception (
            result_id,
            run_id,
            feed_type,
            working_row_id,
            business_id,
            severity_snapshot,
            detected_value
        )
        SELECT
            %s,
            %s,
            %s,
            failures.working_row_id,
            failures.business_id,
            %s,
            failures.detected_value
        FROM (
            {spec.failures_sql}
        ) AS failures
    """

    params = (
        result_id,
        run_id,
        spec.feed_type,
        rule["severity"],
        *spec.failure_params(
            run_id,
            cfg,
        ),
    )

    cur.execute(
        insert_exceptions_sql,
        params,
    )

    records_failed = int(
        cur.rowcount
    )

    # ---------------------------------------------------------------
    # 4. Compute auditable failure rate on a 0..1 ratio scale.
    # ---------------------------------------------------------------
    if records_evaluated == 0:
        failure_rate = Decimal("0")
    else:
        failure_rate = (
            Decimal(records_failed)
            / Decimal(records_evaluated)
        )

    threshold = Decimal(
        rule["threshold"]
    )

    pass_fail = (
        failure_rate <= threshold
    )

    # ---------------------------------------------------------------
    # 5. Finalize immutable run/rule result.
    # ---------------------------------------------------------------
    cur.execute(
        """
        UPDATE dq.data_quality_result
        SET
            records_failed = %s,
            failure_rate = %s,
            pass_fail = %s,
            executed_at = now()
        WHERE result_id = %s
        """,
        (
            records_failed,
            failure_rate,
            pass_fail,
            result_id,
        ),
    )

    logger.info(
        "DQ rule %s: evaluated=%s failed=%s "
        "failure_rate=%s pass=%s",
        rule_key,
        records_evaluated,
        records_failed,
        failure_rate,
        pass_fail,
    )

    return {
        "rule_key": rule_key,
        "result_id": result_id,
        "feed_type": spec.feed_type,
        "records_evaluated": records_evaluated,
        "records_failed": records_failed,
        "failure_rate": failure_rate,
        "pass_fail": pass_fail,
    }


def _execute_rules(
    cur,
    run_id: int,
    cfg: dict,
    rules: list[dict],
    *,
    fail_after_rule_key: str | None = None,
) -> list[dict]:
    """
    Execute the complete active registry set.

    fail_after_rule_key is acceptance-test-only and is used later to
    prove that the transaction rolls back cleanly.
    """
    results = []

    for rule in rules:
        result = _execute_one_rule(
            cur,
            run_id,
            cfg,
            rule,
        )

        results.append(result)

        if (
            fail_after_rule_key is not None
            and rule["rule_key"]
            == fail_after_rule_key
        ):
            raise RuntimeError(
                "FORCED_DQ_ROLLBACK_TEST after "
                f"{fail_after_rule_key}"
            )

    return results


# ===========================================================================
# Early-warning monitoring
# ===========================================================================

def _metric_actual_value(
    cur,
    run_id: int,
    metric: str,
) -> Decimal:
    """
    Compute one current-run monitoring metric.

    dq_failure_rate is intentionally stored as a 0..1 ratio:
        SUM(records_failed) / SUM(records_evaluated)
    """

    if metric == "transaction_volume":
        cur.execute(
            """
            SELECT COUNT(*) AS actual_value
            FROM silver.transaction_working
            WHERE run_id = %s
            """,
            (run_id,),
        )

        return Decimal(
            cur.fetchone()["actual_value"]
        )

    if metric == "settlement_volume":
        cur.execute(
            """
            SELECT COUNT(*) AS actual_value
            FROM silver.settlement_working
            WHERE run_id = %s
            """,
            (run_id,),
        )

        return Decimal(
            cur.fetchone()["actual_value"]
        )

    if metric == "dq_failure_rate":
        cur.execute(
            """
            SELECT
                COALESCE(
                    SUM(records_failed)::numeric
                    / NULLIF(
                        SUM(records_evaluated),
                        0
                    ),
                    0
                ) AS actual_value
            FROM dq.data_quality_result
            WHERE run_id = %s
            """,
            (run_id,),
        )

        return Decimal(
            cur.fetchone()["actual_value"]
        )

    raise ValueError(
        f"Unsupported early-warning metric: {metric}"
    )


def _history_stats(
    cur,
    business_date,
    metric: str,
    history_window: int,
) -> tuple[
    Decimal | None,
    Decimal | None,
    int,
]:
    """
    Return baseline, population stddev and observation count.

    Important:
    - only PRIOR business dates are eligible;
    - the most recent N prior observations are selected FIRST;
    - aggregation happens only after that limited history set exists.
    """

    cur.execute(
        """
        SELECT
            AVG(actual_value) AS baseline_value,
            STDDEV_POP(actual_value) AS stddev_value,
            COUNT(*) AS history_count
        FROM (
            SELECT actual_value
            FROM dq.early_warning_result
            WHERE metric = %s
              AND business_date < %s
              AND actual_value IS NOT NULL
            ORDER BY
                business_date DESC,
                run_id DESC
            LIMIT %s
        ) AS prior_history
        """,
        (
            metric,
            business_date,
            history_window,
        ),
    )

    row = cur.fetchone()

    baseline_value = (
        Decimal(row["baseline_value"])
        if row["baseline_value"] is not None
        else None
    )

    stddev_value = (
        Decimal(row["stddev_value"])
        if row["stddev_value"] is not None
        else None
    )

    history_count = int(
        row["history_count"]
    )

    return (
        baseline_value,
        stddev_value,
        history_count,
    )


def _execute_early_warning(
    cur,
    run_id: int,
    business_date,
    cfg: dict,
) -> list[dict]:
    """
    Execute the three currently operational early-warning metrics:

    - transaction_volume
    - settlement_volume
    - dq_failure_rate

    recon_exception_rate remains explicitly configured but disabled until
    the reconciliation block exists.
    """

    ew_cfg = cfg["early_warning"]

    history_window = int(
        ew_cfg["history_window"]
    )

    minimum_history = int(
        ew_cfg["minimum_history"]
    )

    stddev_multiplier = Decimal(
        str(
            ew_cfg[
                "stddev_multiplier"
            ]
        )
    )

    flagged_severity = str(
        ew_cfg["flagged_severity"]
    )

    operational_metrics = (
        "transaction_volume",
        "settlement_volume",
        "dq_failure_rate",
    )

    results = []

    for metric in operational_metrics:

        metric_cfg = (
            ew_cfg["metrics"]
            .get(metric, {})
        )

        if not bool(
            metric_cfg.get(
                "enabled",
                False,
            )
        ):
            continue

        actual_value = (
            _metric_actual_value(
                cur,
                run_id,
                metric,
            )
        )

        (
            baseline_value,
            stddev_value,
            history_count,
        ) = _history_stats(
            cur,
            business_date,
            metric,
            history_window,
        )

        # -----------------------------------------------------------
        # Explicit three-state monitoring behavior.
        # -----------------------------------------------------------
        if history_count < minimum_history:

            expected_low = None
            expected_high = None

            monitoring_status = (
                "INSUFFICIENT_HISTORY"
            )

            severity = None

        else:

            stddev_value = (
                stddev_value
                or Decimal("0")
            )

            expected_low = (
                baseline_value
                - stddev_multiplier
                * stddev_value
            )

            expected_high = (
                baseline_value
                + stddev_multiplier
                * stddev_value
            )

            # Counts and rates cannot be negative.
            expected_low = max(
                Decimal("0"),
                expected_low,
            )

            if metric == "dq_failure_rate":
                expected_high = min(
                    Decimal("1"),
                    expected_high,
                )

            if (
                expected_low
                <= actual_value
                <= expected_high
            ):
                monitoring_status = "OK"
                severity = None

            else:
                monitoring_status = "FLAGGED"
                severity = flagged_severity

        cur.execute(
            """
            INSERT INTO dq.early_warning_result (
                run_id,
                business_date,
                metric,
                actual_value,
                baseline_value,
                expected_low,
                expected_high,
                history_observation_count,
                monitoring_status,
                severity
            )
            VALUES (
                %s,
                %s,
                %s,
                %s,
                %s,
                %s,
                %s,
                %s,
                %s,
                %s
            )
            """,
            (
                run_id,
                business_date,
                metric,
                actual_value,
                baseline_value,
                expected_low,
                expected_high,
                history_count,
                monitoring_status,
                severity,
            ),
        )

        logger.info(
            "EW metric %s: actual=%s "
            "history=%s status=%s",
            metric,
            actual_value,
            history_count,
            monitoring_status,
        )

        results.append(
            {
                "metric": metric,
                "actual_value": actual_value,
                "baseline_value": baseline_value,
                "expected_low": expected_low,
                "expected_high": expected_high,
                "history_count": history_count,
                "monitoring_status": monitoring_status,
                "severity": severity,
            }
        )

    return results


# ===========================================================================
# Complete atomic Phase 10 DQ stage
# ===========================================================================

def execute_dq_stage(
    run_id: int,
    *,
    dq_config_path: str | Path = DEFAULT_DQ_CONFIG,
    fail_after_rule_key: str | None = None,
) -> dict:
    """
    Execute rules + early warning atomically for one existing scenario run.

    Transaction contract:

        BEGIN
          SET ROLE reconcileiq_dq
          validate run/config/working feeds
          delete old DQ output for run
          rebuild all rule results + exceptions
          compute early-warning results
        COMMIT

    Any failure rolls the entire attempted rebuild back.

    fail_after_rule_key is acceptance-test-only and is used later to prove
    rollback behavior. Production callers leave it as None.
    """

    cfg = load_dq_config(
        dq_config_path
    )

    conn = psycopg2.connect(
        DB_DSN
    )

    conn.autocommit = False

    try:

        with conn.cursor(
            cursor_factory=RealDictCursor
        ) as cur:

            # -------------------------------------------------------
            # Security boundary.
            # -------------------------------------------------------
            _set_dq_role(cur)

            # -------------------------------------------------------
            # Existing run lineage.
            # -------------------------------------------------------
            run_context = (
                _load_run_context(
                    cur,
                    run_id,
                )
            )

            run_config_version = str(
                run_context[
                    "config_version"
                ]
            )

            dq_config_version = str(
                cfg["version"]
            )

            if (
                run_config_version
                != dq_config_version
            ):
                raise RuntimeError(
                    "DQ config-version mismatch: "
                    f"run={run_config_version}, "
                    f"dq_config={dq_config_version}"
                )

            # -------------------------------------------------------
            # Phase 9 materialization must already exist.
            # -------------------------------------------------------
            (
                txn_count,
                stl_count,
            ) = _working_counts(
                cur,
                run_id,
            )

            if (
                txn_count <= 0
                or stl_count <= 0
            ):
                raise RuntimeError(
                    "DQ requires materialized "
                    "run-scoped working feeds: "
                    f"transactions={txn_count}, "
                    f"settlements={stl_count}"
                )

            # -------------------------------------------------------
            # Registry resolution.
            # -------------------------------------------------------
            active_rules = (
                _load_active_rules(
                    cur,
                    run_config_version,
                )
            )

            # -------------------------------------------------------
            # Same-run atomic delete/rebuild.
            # -------------------------------------------------------
            _clear_prior_run_output(
                cur,
                run_id,
            )

            rule_results = (
                _execute_rules(
                    cur,
                    run_id,
                    cfg,
                    active_rules,
                    fail_after_rule_key=(
                        fail_after_rule_key
                    ),
                )
            )

            # -------------------------------------------------------
            # Early warning executes in the SAME transaction.
            # -------------------------------------------------------
            early_warning_results = (
                _execute_early_warning(
                    cur,
                    run_id,
                    run_context[
                        "business_date"
                    ],
                    cfg,
                )
            )

            total_evaluated = sum(
                result[
                    "records_evaluated"
                ]
                for result in rule_results
            )

            total_failures = sum(
                result[
                    "records_failed"
                ]
                for result in rule_results
            )

        conn.commit()

        return {
            "run_id": run_id,
            "current_role": (
                "reconcileiq_dq"
            ),
            "config_version": (
                run_config_version
            ),
            "working_transactions": (
                txn_count
            ),
            "working_settlements": (
                stl_count
            ),
            "rules_executed": len(
                rule_results
            ),
            "records_evaluated": (
                total_evaluated
            ),
            "exceptions_written": (
                total_failures
            ),
            "early_warning_results": len(
                early_warning_results
            ),
            "rule_results": (
                rule_results
            ),
            "early_warning": (
                early_warning_results
            ),
            "errors": None,

            # Existing Phase 8 orchestration contract.
            "rows_in": (
                total_evaluated
            ),
            "rows_out": (
                len(rule_results)
                + total_failures
                + len(
                    early_warning_results
                )
            ),
            "rows_rejected": 0,
            "aux": {
                "rules_executed": len(
                    rule_results
                ),
                "exceptions_written": (
                    total_failures
                ),
                "early_warning_results": len(
                    early_warning_results
                ),
            },
        }

    except Exception:

        conn.rollback()
        raise

    finally:

        conn.close()
