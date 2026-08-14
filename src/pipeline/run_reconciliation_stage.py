"""
Phase 11 reconciliation-stage launcher.

The existing Phase 8 _run_stage helper owns pipeline-stage lineage.
The reconciliation worker itself runs separately under reconcileiq_recon.
"""

from __future__ import annotations

import argparse
from typing import Any

import psycopg2

from src.pipeline.run_pipeline import _run_stage
from src.recon.reconciliation_engine import (
    DB_DSN,
    execute_reconciliation_stage,
)


def run_reconciliation_pipeline_stage(
    run_id: int,
    fail_after_step: str | None = None,
) -> dict[str, Any]:
    result: dict[str, Any] = {}

    def adapter(_stage_conn: Any) -> dict[str, Any]:
        metrics = execute_reconciliation_stage(
            run_id,
            fail_after_step=fail_after_step,
        )
        result.update(metrics)
        return metrics

    conn = psycopg2.connect(DB_DSN)
    conn.autocommit = False

    try:
        ok = _run_stage(
            conn,
            run_id,
            "reconciliation",
            adapter,
        )
    finally:
        conn.close()

    if not ok:
        raise RuntimeError(
            "reconciliation pipeline stage failed"
        )

    return result


def main() -> None:
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "run_id",
        type=int,
    )

    parser.add_argument(
        "--fail-after-step",
        choices=[
            "classifier",
            "results",
            "participants",
            "exceptions",
            "bridge",
        ],
        default=None,
    )

    args = parser.parse_args()

    metrics = run_reconciliation_pipeline_stage(
        args.run_id,
        fail_after_step=args.fail_after_step,
    )

    print("===== RECONCILIATION COMPLETE =====")

    for key, value in metrics.items():
        print(f"{key}={value}")


if __name__ == "__main__":
    main()
