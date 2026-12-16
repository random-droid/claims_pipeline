-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Day 2: check the pipeline's data quality results
-- MAGIC Run after the pipeline in `02_pipeline.sql` has finished.
-- MAGIC Expected with all 4 claims parts loaded: bronze 1,341 rows, silver 1,338, dropped 3
-- MAGIC (2 by `valid_charges`, 1 by `age_present`), `known_region` 0 failures.
-- MAGIC The 3 dropped rows are in `quarantine_claims`, and every region in `reconciliation_claims` is reconciled.

-- COMMAND ----------

-- Row counts per layer
SELECT 'bronze_claims' AS layer, count(*) AS row_count FROM workspace.claims_pipeline.bronze_claims
UNION ALL
SELECT 'silver_claims', count(*) FROM workspace.claims_pipeline.silver_claims
UNION ALL
SELECT 'quarantine_claims', count(*) FROM workspace.claims_pipeline.quarantine_claims
UNION ALL
SELECT 'silver_claim_notes', count(*) FROM workspace.claims_pipeline.silver_claim_notes

-- COMMAND ----------

-- Which rows did not make it to silver
SELECT b.claim_id, b.age, b.charges, b._source_file
FROM workspace.claims_pipeline.bronze_claims b
LEFT ANTI JOIN workspace.claims_pipeline.silver_claims s ON b.claim_id = s.claim_id

-- COMMAND ----------

-- The same rows in quarantine, with the rules they failed
SELECT claim_id, age, charges, failed_rules, _source_file, _quarantined_at
FROM workspace.claims_pipeline.quarantine_claims
ORDER BY claim_id

-- COMMAND ----------

-- Reconciliation: is_reconciled should be true for every region
SELECT * FROM workspace.claims_pipeline.reconciliation_claims ORDER BY region

-- COMMAND ----------

-- Expectation results from the pipeline event log: passed and failed rows per rule, per update
SELECT
  timestamp,
  e.name            AS expectation,
  e.passed_records,
  e.failed_records
FROM (
  SELECT
    timestamp,
    explode(from_json(
      details:flow_progress.data_quality.expectations,
      'array<struct<name: string, dataset: string, passed_records: int, failed_records: int>>'
    )) AS e
  FROM event_log(TABLE(workspace.claims_pipeline.silver_claims))
  WHERE event_type = 'flow_progress'
    AND details:flow_progress.data_quality.expectations IS NOT NULL
)
ORDER BY timestamp DESC

-- COMMAND ----------

-- The gold table
SELECT * FROM workspace.claims_pipeline.gold_charges_by_segment ORDER BY region, smoker
