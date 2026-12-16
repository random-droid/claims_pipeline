-- Day 2: Lakeflow Spark Declarative Pipeline, bronze -> silver -> gold.
-- This is a pipeline source file, not a notebook: attach it to a pipeline and run the pipeline.
-- Run 00_setup.sql once first: it creates the schema workspace.claims_pipeline.
-- It reads the same landing folders as the Day 1 notebook, with its own tables and checkpoints.

-- BRONZE: raw files as they arrived (read_files = Auto Loader in SQL)

CREATE OR REFRESH STREAMING TABLE workspace.claims_pipeline.bronze_claims
COMMENT "Raw claims CSV files, as they arrived"
AS SELECT
  *,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '/Volumes/workspace/claims/raw/landing/claims',
  format => 'csv',
  header => true
);

CREATE OR REFRESH STREAMING TABLE workspace.claims_pipeline.bronze_claim_notes
COMMENT "Raw synthetic claim notes (JSONL), as they arrived"
AS SELECT
  *,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '/Volumes/workspace/claims/raw/landing/notes',
  format => 'json'
);


-- SILVER: typed, cleaned, with data quality rules (expectations)
--   ON VIOLATION DROP ROW  -> bad row is dropped and counted
--   ON VIOLATION FAIL UPDATE -> whole update fails
--   no ON VIOLATION        -> row is kept, failure is only counted (warn)

CREATE OR REFRESH STREAMING TABLE workspace.claims_pipeline.silver_claims (
  CONSTRAINT valid_charges EXPECT (charges IS NOT NULL AND charges > 0) ON VIOLATION DROP ROW,
  CONSTRAINT age_present   EXPECT (age IS NOT NULL)                     ON VIOLATION DROP ROW,
  CONSTRAINT known_region  EXPECT (region IN ('northeast', 'northwest', 'southeast', 'southwest'))
)
COMMENT "Cleaned claims; rows with bad charges or missing age are dropped"
AS SELECT
  claim_id,
  CAST(age AS INT)         AS age,
  lower(sex)               AS sex,
  CAST(bmi AS DOUBLE)      AS bmi,
  CAST(children AS INT)    AS children,
  lower(smoker) = 'yes'    AS smoker,
  lower(region)            AS region,
  CAST(charges AS DOUBLE)  AS charges,
  _source_file,
  _ingested_at
FROM STREAM(workspace.claims_pipeline.bronze_claims);

-- Quarantine: the rows silver_claims drops, kept as they arrived, with the reason.
-- Keep these conditions in step with the DROP ROW rules above; reconciliation_claims flags a mismatch.
CREATE OR REFRESH STREAMING TABLE workspace.claims_pipeline.quarantine_claims
COMMENT "Claims rejected by the silver rules, with the rules they failed"
AS SELECT
  *,
  concat_ws(', ',
    CASE WHEN charges IS NULL OR charges <= 0 THEN 'valid_charges' END,
    CASE WHEN age IS NULL THEN 'age_present' END
  ) AS failed_rules,
  current_timestamp() AS _quarantined_at
FROM STREAM(workspace.claims_pipeline.bronze_claims)
WHERE charges IS NULL OR charges <= 0 OR age IS NULL;

CREATE OR REFRESH STREAMING TABLE workspace.claims_pipeline.silver_claim_notes (
  CONSTRAINT has_text EXPECT (note_text IS NOT NULL AND length(note_text) > 0) ON VIOLATION DROP ROW
)
COMMENT "Claim notes ready for LLM extraction on Day 3"
AS SELECT
  claim_id,
  note_text,
  _ingested_at
FROM STREAM(workspace.claims_pipeline.bronze_claim_notes);


-- GOLD: aggregate for reporting

CREATE OR REFRESH MATERIALIZED VIEW workspace.claims_pipeline.gold_charges_by_segment
COMMENT "Claim count and average charges by region and smoker status"
AS SELECT
  region,
  smoker,
  count(*)                 AS claims,
  round(avg(charges), 2)   AS avg_charges,
  round(avg(bmi), 1)       AS avg_bmi
FROM workspace.claims_pipeline.silver_claims
GROUP BY region, smoker;


-- RECONCILIATION: every claim in bronze must be in silver or quarantine, per region

CREATE OR REFRESH MATERIALIZED VIEW workspace.claims_pipeline.reconciliation_claims (
  CONSTRAINT all_claims_accounted_for EXPECT (is_reconciled)
)
COMMENT "Bronze compared with silver + quarantine: claim counts and total charges by region"
AS
WITH landed AS (
  SELECT
    coalesce(lower(region), 'unknown') AS region,
    count(*)                           AS claims,
    coalesce(sum(charges), 0)          AS charges
  FROM workspace.claims_pipeline.bronze_claims
  GROUP BY coalesce(lower(region), 'unknown')
),
processed_rows AS (
  SELECT region, charges FROM workspace.claims_pipeline.silver_claims
  UNION ALL
  SELECT lower(region) AS region, charges FROM workspace.claims_pipeline.quarantine_claims
),
processed AS (
  SELECT
    coalesce(region, 'unknown') AS region,
    count(*)                    AS claims,
    coalesce(sum(charges), 0)   AS charges
  FROM processed_rows
  GROUP BY coalesce(region, 'unknown')
)
SELECT
  coalesce(l.region, p.region)     AS region,
  coalesce(l.claims, 0)            AS landed_claims,
  coalesce(p.claims, 0)            AS processed_claims,
  round(coalesce(l.charges, 0), 2) AS landed_charges,
  round(coalesce(p.charges, 0), 2) AS processed_charges,
  coalesce(l.claims, 0) = coalesce(p.claims, 0)
    AND abs(coalesce(l.charges, 0) - coalesce(p.charges, 0)) < 0.01 AS is_reconciled
FROM landed l
FULL OUTER JOIN processed p ON l.region = p.region;
