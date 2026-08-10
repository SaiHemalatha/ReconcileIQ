-- ReconcileIQ — DDL 00: schemas
-- Creates the seven namespaces for the medallion layers and functional domains.
-- IF NOT EXISTS makes this file safe to re-run (idempotent).

CREATE SCHEMA IF NOT EXISTS bronze;   -- immutable raw landing
CREATE SCHEMA IF NOT EXISTS silver;   -- standardized baseline + defected working feeds + quarantine
CREATE SCHEMA IF NOT EXISTS dq;       -- data quality rules, results, exceptions, early-warning
CREATE SCHEMA IF NOT EXISTS recon;    -- reconciliation runs, cases, participants, exceptions
CREATE SCHEMA IF NOT EXISTS gold;     -- curated facts/dimensions + analytical views
CREATE SCHEMA IF NOT EXISTS meta;     -- control plane: runs, config snapshots, isolated ground truth
CREATE SCHEMA IF NOT EXISTS ai;       -- AI artifacts: recommendations, reviews, evidence, response log
