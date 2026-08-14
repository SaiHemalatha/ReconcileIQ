"""
ReconcileIQ — Phase 10 DQ stage launcher.

Uses the existing Phase 8 pipeline_stage_run orchestration mechanism.
DQ is NOT appended to the immutable-baseline STAGES list.
A DQ failure records a FAILED stage attempt but does not rewrite the
existing pipeline_run status.
"""

from __future__ import annotations

import argparse
import os

import psycopg2

from src.dq.dq_engine import execute_dq_stage
from src.pipeline.run_pipeline import _run_stage


DB_DSN = os.getenv(
    "RECONCILEIQ_DB_DSN",
    "dbname=reconcileiq user=hema",
)


def run_dq_pipeline_stage(
    run_id: int,
    *,
    fail_after_rule_key: str | None = None,
) -> int:
    def adapter(execution_run_id: int) -> dict:
        return execute_dq_stage(
            execution_run_id,
            fail_after_rule_key=fail_after_rule_key,
        )

    conn = psycopg2.connect(DB_DSN)

    try:
        ok = _run_stage(
            conn,
            run_id,
            "dq",
            adapter,
        )

        if not ok:
            raise RuntimeError(
                f"DQ pipeline stage failed for run_id={run_id}"
            )

        return run_id

    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "run_id",
        type=int,
    )

    parser.add_argument(
        "--fail-after-rule",
        default=None,
    )

    args = parser.parse_args()

    run_dq_pipeline_stage(
        args.run_id,
        fail_after_rule_key=args.fail_after_rule,
    )


if __name__ == "__main__":
    main()
