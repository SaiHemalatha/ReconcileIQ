# ReconcileIQ

**AI Data Quality & Reconciliation Copilot for payment operations**

ReconcileIQ is an end-to-end data engineering, reconciliation, analytics, and AI evidence project built on a deterministic payments benchmark. It ingests PaySim transactions, creates an immutable settlement baseline, injects controlled defects into isolated working feeds, detects data-quality failures, reconciles transactions to settlements, publishes a governed Gold layer, builds immutable AI evidence, evaluates outputs against ground truth, and serves operations through Streamlit and Power BI.

The project emphasizes production-minded engineering: **determinism, lineage, idempotency, least privilege, immutable evidence, and executable acceptance tests**.

## Portfolio Highlights

- **6,362,620** Bronze/Silver baseline transactions
- **4,963,336** immutable baseline settlements across **32** batches
- **8,000** deterministic Scenario A ground-truth events
- **806,760** reconciliation cases
- **798,760 MATCHED** and **8,000 exceptions**
- **$1,099,249,633.01** exception value at risk
- **8,013** canonical immutable AI evidence bundles
- Evaluation: **1.0 accuracy / macro precision / macro recall / macro F1**
- **0 false positives**, **0 false negatives**
- **100% AI evidence coverage**
- Phase 18 production-readiness regression: **15 passed**
- Complete repository collection: **25 tests**

## Business Problem

Payment operations teams often compare transaction and settlement systems that disagree in subtle ways: records can be duplicated, missing, delayed, malformed, failed, or financially inconsistent. A useful system must do more than flag rows. It should preserve lineage, explain each reconciliation outcome, support analytics, and keep AI explanations grounded in trusted evidence.

ReconcileIQ addresses that by separating immutable baselines, mutable scenario feeds, deterministic ground truth, operational logic, analytics serving, AI evidence, and evaluation.

## Architecture

```mermaid
flowchart TD
    A[PaySim CSV] --> B[Bronze Raw Transactions]
    B --> C[Silver Immutable Transaction Baseline]
    C --> D[Immutable Settlement Baseline]
    C --> E[Scenario A Working Feeds]
    D --> E
    E --> F[Data Quality Engine]
    E --> G[Reconciliation Engine]
    F --> H[Gold Layer]
    G --> H
    H --> I[AI Evidence Layer]
    I --> J[AI Copilot]
    H --> K[Streamlit Operations UI]
    H --> L[Power BI Serving Views]
    G --> M[Deterministic Evaluation]
    N[Ground Truth] --> M
    I --> M
```

## Core Layers

### Bronze and Silver

Bronze stores raw PaySim transactions with source lineage. Silver establishes the immutable analytical baseline. Settlement simulation deterministically derives eligible settlements from the baseline configuration.

Baseline business rules live in:

```text
config/baseline_config.yaml
```

### Scenario Working Layer

Scenario A is defined in:

```text
config/scenarios/scenario_a.yaml
```

It materializes isolated working transaction and settlement feeds, freezes a deterministic defect plan, applies anomalies, and records ground truth without mutating the immutable baseline.

Ground truth records **what was injected**, not the reconciliation engine's expected answer. This keeps evaluation independent of production classification logic.

### Data Quality

The DQ engine evaluates transaction and settlement quality with a versioned rule registry. Scenario A produces the intended duplicate and reference-integrity failures while preserving control populations.

### Reconciliation

The reconciliation engine produces case headers, participant lineage, exception detail, and bridges. It separates business case identity from physical row identity so rebuilds can remain logically stable.

### Gold

The Gold layer publishes analytics-ready dimensions and facts for transactions, settlements, reconciliation, DQ, pipeline runs, and early warning.

### AI Evidence and Copilot

The evidence layer creates immutable, hash-addressed bundles for AI consumption. The copilot operates across this bounded evidence layer rather than unrestricted operational tables.

### Evaluation

The evaluator maps deterministic ground truth to reconciliation outcomes through stable business identity and separately checks AI evidence coverage.

### Serving

- **Streamlit** provides the operations copilot and investigation interface.
- **Power BI** reads authorized Gold-layer views through a dedicated serving role.
- Security roles isolate operational UI, AI, and BI access.

## Scenario A Benchmark

Scope:

```text
transaction_date: 2024-01-01 through 2024-01-02 UTC
effective_seed: 42
```

Pristine pre-injection scope:

| Population | Rows |
|---|---:|
| All transactions | 1,029,493 |
| Settlement-eligible transactions | 805,760 |
| CASH_IN controls | 223,733 |
| Linked baseline settlements | 805,760 |

Injected anomaly suite:

| Anomaly | Count |
|---|---:|
| DUPLICATE_TRANSACTION | 1,000 |
| DUPLICATE_SETTLEMENT | 1,000 |
| AMOUNT_MISMATCH | 1,000 |
| LATE_SETTLEMENT | 1,000 |
| SETTLEMENT_FAILED | 1,000 |
| PENDING_BEYOND_SLA | 1,000 |
| MISSING_SETTLEMENT | 1,000 |
| INVALID_REFERENCE | 500 |
| ORPHAN_SETTLEMENT | 500 |
| **Total** | **8,000** |

The first seven anomaly types claim disjoint existing transaction cases. Invalid-reference and orphan-settlement events use reserved synthetic namespaces.

## Canonical Scenario A Results

Preserved benchmark:

```text
run_id = 12
```

### Working and Ground Truth

| Dataset | Rows |
|---|---:|
| transaction_working | 1,030,493 |
| settlement_working | 806,760 |
| Ground-truth events | 8,000 |
| Ground-truth refs | 12,000 |

### Reconciliation

| Metric | Value |
|---|---:|
| Cases | 806,760 |
| MATCHED | 798,760 |
| Exceptions | 8,000 |

### Gold

| Fact | Rows |
|---|---:|
| fact_transaction | 1,030,493 |
| fact_settlement | 806,760 |
| fact_reconciliation_case | 806,760 |
| fact_reconciliation_exception | 8,000 |
| fact_dq_result | 12 |
| fact_pipeline_run | 1 |
| fact_early_warning | 3 |

**Exception Value at Risk:** `$1,099,249,633.01`

### AI Evidence

| Bundle Type | Count |
|---|---:|
| Run summary | 1 |
| DQ rule bundles | 12 |
| Reconciliation exception bundles | 8,000 |
| **Canonical immutable bundles** | **8,013** |

### Evaluation

| Metric | Result |
|---|---:|
| Ground truth mapped one-to-one | 8,000 / 8,000 |
| Accuracy | 1.0 |
| Macro precision | 1.0 |
| Macro recall | 1.0 |
| Macro F1 | 1.0 |
| False positives | 0 |
| False negatives | 0 |
| AI evidence coverage | 100% |

## Phase 18 Production-Readiness Finding

Production-readiness UAT intentionally rebuilt reconciliation and exposed a material idempotency defect: surrogate IDs and timestamps changed after rebuild, which originally caused immutable AI evidence to duplicate from **8,013** to **16,014** bundles.

The fix changed reconciliation evidence identity to stable business identity:

```text
(primary_status, transaction_id, settlement_id)
```

Volatile reconciliation IDs, exception IDs, participant IDs, `evaluated_at`, and `detected_at` are excluded from immutable identity. Run-summary `duration_seconds` is also excluded.

After rebuilding reconciliation with a different surrogate-ID range, rebuilding evidence produced:

```text
candidate_bundles = 8013
inserted_bundles = 0
run_bundle_count = 8013
```

The evaluator also maps evidence through stable business identity. This verifies that a logically identical rebuild does not create duplicate immutable evidence.

## Repository Structure

```text
config/                 Versioned baseline, DQ, recon, and scenario configuration
data/                   Dataset instructions; raw PaySim data is git-ignored
docs/                   BI serving contract and project documentation
notebooks/              Raw profiling notebook
sql/ddl/                PostgreSQL schemas, tables, roles, security, serving views
src/ingestion/          Bronze ingestion
src/transformation/     Silver transaction transformation
src/settlement/         Deterministic settlement simulation
src/phase9/             Scenario config, preflight, anomaly planning/injection
src/dq/                 Data-quality engine
src/recon/              Reconciliation engine
src/gold/               Gold-layer builder
src/ai/                 Evidence builder and copilot
src/evaluation/         Ground-truth evaluator
src/pipeline/           Pipeline stage orchestration
src/ui/                 Streamlit application and governed data access
src/bi/                 Power BI acceptance boundary
src/uat/                Production-readiness UAT
tests/                  Cross-layer acceptance tests
```

## Technology Stack

Python · PostgreSQL · SQL · pandas · NumPy · psycopg2 · SQLAlchemy · PyYAML · pytest · Streamlit · Altair · Power BI · Git

## Data Source

ReconcileIQ uses the **PaySim synthetic mobile-money dataset**. The raw dataset is intentionally not committed.

See:

```text
data/README.md
```

for source, license, and download instructions.

The baseline orchestrator expects the local CSV at:

```text
data/PS_20174392719_1491204439457_log.csv
```

## Local Environment

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

The project uses a local PostgreSQL database named `reconcileiq`. Some baseline modules currently contain local development DSN defaults; adapt those values for another workstation before executing a fresh environment.

Database DDL is versioned under `sql/ddl/` from `00_schemas.sql` through `15_bi_serving.sql`.

## Verified Execution Interfaces

Baseline pipeline:

```bash
python -m src.pipeline.run_pipeline
```

DQ for an already materialized run:

```bash
python -m src.pipeline.run_dq_stage <RUN_ID>
```

Reconciliation:

```bash
python -m src.pipeline.run_reconciliation_stage <RUN_ID>
```

Gold:

```bash
python -m src.gold.gold_layer --run-id <RUN_ID>
```

AI evidence:

```bash
python -m src.ai.evidence_builder --run-id <RUN_ID>
```

Evaluation:

```bash
python -m src.evaluation.evaluator --run-id <RUN_ID>
```

Streamlit:

```bash
streamlit run src/ui/app.py
```

The Streamlit app reads `RECONCILEIQ_DB_DSN` when provided. AI credentials remain environment-based and are excluded from Git.

## Testing Strategy

ReconcileIQ uses permanent acceptance tests as executable contracts. Coverage includes:

- Scenario A configuration, preflight, deterministic anomaly planning, and injection
- DQ behavior
- reconciliation correctness and rebuild behavior
- Gold materialization
- immutable AI evidence
- copilot security boundary
- deterministic evaluation
- Streamlit serving
- Power BI serving
- Phase 18 production-readiness UAT

Final Phase 18 regression:

```text
15 passed
```

Complete repository collection:

```text
22 tests
```

## Security and Governance

Key controls include:

- immutable baseline separated from scenario working feeds,
- isolated ground truth,
- least-privilege application and serving roles,
- AI access through immutable evidence rather than unrestricted tables,
- hash-addressed evidence,
- read-only BI serving views,
- secrets excluded through `.gitignore`,
- raw source data excluded from Git.

See `docs/powerbi_model_contract.md` for the Power BI serving contract.

## Engineering Principles Demonstrated

**Determinism** — fixed seed and stable business identities make the benchmark reproducible.

**Idempotency** — repeated logical builds must not silently duplicate outcomes or evidence.

**Lineage** — configuration snapshots, pipeline runs, physical participants, ground truth, Gold facts, and evidence remain traceable.

**Independent evaluation** — ground truth describes injected facts rather than expected classifier labels.

**Decimal-safe financial logic** — monetary and tolerance calculations use Decimal/PostgreSQL NUMERIC semantics.

**Separation of concerns** — baseline creation, anomaly injection, DQ, reconciliation, Gold, AI evidence, evaluation, and serving remain distinct responsibilities.

## Current Status

Phases **2–18 are complete**.

Latest production-readiness commit before portfolio packaging:

```text
1cac51f Complete Phase 18 production-readiness UAT
```

Phase 19 packages the accepted implementation for portfolio presentation without redesigning completed phases.
