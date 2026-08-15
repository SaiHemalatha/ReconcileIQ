from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
README = ROOT / "README.md"

REQUIRED_SECTIONS = [
    "# ReconcileIQ",
    "## Portfolio Highlights",
    "## Business Problem",
    "## Architecture",
    "## Scenario A Benchmark",
    "## Canonical Scenario A Results",
    "## Phase 18 Production-Readiness Finding",
    "## Repository Structure",
    "## Technology Stack",
    "## Data Source",
    "## Local Environment",
    "## Verified Execution Interfaces",
    "## Testing Strategy",
    "## Security and Governance",
    "## Engineering Principles Demonstrated",
    "## Current Status",
]

REQUIRED_PATHS = [
    "config/baseline_config.yaml",
    "config/scenarios/scenario_a.yaml",
    "data/README.md",
    "docs/powerbi_model_contract.md",
    "src/pipeline/run_pipeline.py",
    "src/pipeline/run_dq_stage.py",
    "src/pipeline/run_reconciliation_stage.py",
    "src/gold/gold_layer.py",
    "src/ai/evidence_builder.py",
    "src/evaluation/evaluator.py",
    "src/ui/app.py",
]

CANONICAL_FACTS = [
    "6,362,620",
    "4,963,336",
    "8,000",
    "806,760",
    "798,760 MATCHED",
    "$1,099,249,633.01",
    "8,013",
    "100% AI evidence coverage",
    "run_id = 12",
    "1cac51f Complete Phase 18 production-readiness UAT",
]

VERIFIED_COMMANDS = [
    "python -m src.pipeline.run_pipeline",
    "python -m src.pipeline.run_dq_stage <RUN_ID>",
    "python -m src.pipeline.run_reconciliation_stage <RUN_ID>",
    "python -m src.gold.gold_layer --run-id <RUN_ID>",
    "python -m src.ai.evidence_builder --run-id <RUN_ID>",
    "python -m src.evaluation.evaluator --run-id <RUN_ID>",
    "streamlit run src/ui/app.py",
]


def test_phase19_readme_contract():
    assert README.is_file(), "README.md must exist"
    text = README.read_text(encoding="utf-8")

    for section in REQUIRED_SECTIONS:
        assert section in text, f"README missing section: {section}"

    for fact in CANONICAL_FACTS:
        assert fact in text, f"README missing canonical fact: {fact}"

    for command in VERIFIED_COMMANDS:
        assert command in text, f"README missing verified command: {command}"

    assert "```mermaid" in text
    assert "config/scenario_a.yaml" not in text
    assert "/Users/hema/" not in text
    assert "OPENAI_API_KEY=" not in text


def test_phase19_documented_paths_exist():
    for relative_path in REQUIRED_PATHS:
        assert (ROOT / relative_path).is_file(), f"Documented path missing: {relative_path}"


def test_phase19_backup_artifacts_are_not_documented():
    text = README.read_text(encoding="utf-8")
    forbidden = [
        "phase9_piece2_context.zip",
        "09_roles.sql.pre_piece3_20260812_181118",
        "anomaly_injector.py.pre_anchor_format_fix_20260812_191704",
        "anomaly_injector.py.pre_gt_insert_fix_20260812_182718",
        "test_anomaly_injector.py.pre_fast_retry_20260813_130858",
    ]
    for artifact in forbidden:
        assert artifact not in text, f"README must not document backup artifact: {artifact}"
