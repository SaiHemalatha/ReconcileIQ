# ReconcileIQ Phase 17 - Power BI Model Contract

## Security boundary
Power BI consumes trusted Gold only through reconcileiq_bi.

Authorized views:
- gold.v_bi_run_summary
- gold.v_bi_reconciliation_status
- gold.v_bi_reconciliation_exception
- gold.v_bi_dq_rule_performance
- gold.v_bi_early_warning
- gold.v_bi_transaction_daily
- gold.v_bi_settlement_daily

The BI role has SELECT on these views only.
It must not read Gold base facts, Bronze, Silver, DQ operational tables, recon operational tables, Meta/hidden ground truth, or AI tables.

## Storage mode
Use Power BI Import mode.

## Model
Run Summary is the run dimension.

Create single-direction relationships from Run Summary[run_id] to:
- Reconciliation Status[run_id]
- Reconciliation Exception[run_id]
- DQ Rule Performance[run_id]
- Early Warning[run_id]
- Transaction Daily[run_id]
- Settlement Daily[run_id]

Do not create fact-to-fact relationships.

Create a Power BI Dim Date table and relate it to:
- Reconciliation Status[evaluation_date]
- Reconciliation Exception[evaluation_date]
- DQ Rule Performance[business_date]
- Early Warning[business_date]
- Transaction Daily[transaction_date]
- Settlement Daily[settlement_date]

## Settlement date rule
Blank settlement dates are valid.

Scenario A contains 2,000 undated settlements:
- FAILED = 1,000
- PENDING = 1,000

Do not fabricate dates and do not remove these rows from totals.

## Core DAX measures

Transactions =
SUM ( 'Run Summary'[transaction_rows] )

Settlements =
SUM ( 'Run Summary'[settlement_rows] )

Reconciliation Cases =
SUM ( 'Run Summary'[reconciliation_cases] )

Matched Cases =
SUM ( 'Run Summary'[matched_cases] )

Exception Cases =
SUM ( 'Run Summary'[exception_cases] )

Exception Rate =
DIVIDE ( [Exception Cases], [Reconciliation Cases], 0 )

Exception Value at Risk =
SUM ( 'Run Summary'[exception_value_at_risk] )

DQ Failed Records =
SUM ( 'Run Summary'[dq_failed_records] )

DQ Rules Failed =
SUM ( 'Run Summary'[dq_rules_failed] )

Flagged Early Warnings =
SUM ( 'Run Summary'[flagged_early_warnings] )

DQ Records Evaluated =
SUM ( 'DQ Rule Performance'[records_evaluated] )

DQ Records Failed =
SUM ( 'DQ Rule Performance'[records_failed] )

DQ Failure Rate =
DIVIDE ( [DQ Records Failed], [DQ Records Evaluated], 0 )

Settlement Trend Count =
SUM ( 'Settlement Daily'[settlement_count] )

SLA Compliant Settlements =
SUM ( 'Settlement Daily'[sla_compliant_count] )

SLA Compliance Rate =
DIVIDE ( [SLA Compliant Settlements], [Settlement Trend Count], 0 )

Flagged Metrics =
CALCULATE (
    COUNTROWS ( 'Early Warning' ),
    'Early Warning'[monitoring_status] = "FLAGGED"
)

## Scenario A validation targets
run_id = 12

Transactions = 1,030,493
Settlements = 806,760
Reconciliation Cases = 806,760
Matched Cases = 798,760
Exception Cases = 8,000
Exception Value at Risk = 1,099,249,633.01
DQ Failed Records = 5,000
DQ Rules Failed = 4
Flagged Early Warnings = 0

Exception participant rows = 14,000.

All BI logic remains downstream of trusted Gold.
