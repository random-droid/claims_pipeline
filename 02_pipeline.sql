-- Day 2: Lakeflow Spark Declarative Pipeline, bronze -> silver -> gold.
-- This is a pipeline source file, not a notebook: attach it to a pipeline and run the pipeline.
-- Pipeline settings: catalog `workspace`, schema `claims_pipeline`, serverless.
-- It reads the same landing folders as the Day 1 notebook, with its own tables and checkpoints.


-- BRONZE: raw files as they arrived (read_files = Auto Loader in SQL)

CREATE OR REFRESH STREAMING TABLE bronze_claims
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

CREATE OR REFRESH STREAMING TABLE bronze_claim_notes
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

CREATE OR REFRESH STREAMING TABLE silver_claims (
  CONSTRAINT valid_charges EXPECT (charges > 0)          ON VIOLATION DROP ROW,
  CONSTRAINT age_present   EXPECT (age IS NOT NULL)      ON VIOLATION DROP ROW,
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
FROM STREAM(bronze_claims);

CREATE OR REFRESH STREAMING TABLE silver_claim_notes (
  CONSTRAINT has_text EXPECT (note_text IS NOT NULL AND length(note_text) > 0) ON VIOLATION DROP ROW
)
COMMENT "Claim notes ready for LLM extraction on Day 3"
AS SELECT
  claim_id,
  note_text,
  _ingested_at
FROM STREAM(bronze_claim_notes);


-- GOLD: aggregate for reporting, with liquid clustering instead of partitions / Z-order

CREATE OR REFRESH MATERIALIZED VIEW gold_charges_by_segment
CLUSTER BY (region, smoker)
COMMENT "Claim count and average charges by region and smoker status"
AS SELECT
  region,
  smoker,
  count(*)                 AS claims,
  round(avg(charges), 2)   AS avg_charges,
  round(avg(bmi), 1)       AS avg_bmi
FROM silver_claims
GROUP BY region, smoker;
