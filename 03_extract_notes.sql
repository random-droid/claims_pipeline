-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Day 3, part 1: extract fields from claim notes with `ai_query`, then measure accuracy
-- MAGIC
-- MAGIC Needs the Day 2 pipeline tables in `workspace.claims_pipeline`.
-- MAGIC
-- MAGIC Before running: upload `notes_answer_key.csv` to `/Volumes/workspace/claims/raw/eval/`
-- MAGIC (a separate folder from `landing/`, so no pipeline or LLM call ever reads it).
-- MAGIC
-- MAGIC Run the cells from top to bottom. Each step saves a table, so later cells still work after a restart.
-- MAGIC The `CREATE` cells show no rows; the `SELECT` cells show the results.
-- MAGIC
-- MAGIC If the endpoint name fails, replace `databricks-meta-llama-3-3-70b-instruct` with one from **Serving**.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Extract
-- MAGIC `responseFormat` makes the model return JSON matching the schema, instead of trusting the prompt.
-- MAGIC (Day 1 showed why: asked for "only JSON", the model still wrapped it in ```json fences.)

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.claims_pipeline.note_extractions AS
SELECT
  claim_id,
  note_text,
  ai_query(
    'databricks-meta-llama-3-3-70b-instruct',
    concat(
      'Extract fields from this insurance claim note. ',
      'age: the patient''s exact age in years, or null if the note does not state an exact age. ',
      'smoker: true if the patient currently smokes, false if they do not or quit, null if not mentioned. ',
      'reason: the reason for the visit, in a few words. ',
      'Note: ', note_text
    ),
    responseFormat => 'STRUCT<extraction: STRUCT<age: INT, smoker: BOOLEAN, reason: STRING>>'
  ) AS raw_reply,
  current_timestamp() AS extracted_at
FROM workspace.claims_pipeline.silver_claim_notes

-- COMMAND ----------

-- Look at the raw replies before parsing
SELECT claim_id, note_text, raw_reply
FROM workspace.claims_pipeline.note_extractions
LIMIT 10

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Parse
-- MAGIC The `regexp_replace` strips ```json fences in case the endpoint ignores `responseFormat`.
-- MAGIC A reply that still won't parse gives null fields, and is counted below rather than failing the run.
-- MAGIC Every note states a reason for the visit, so a null reason means the reply was not parsed.

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.claims_pipeline.note_extractions_parsed AS
SELECT
  claim_id,
  note_text,
  from_json(
    regexp_replace(raw_reply, '```json|```', ''),
    'age INT, smoker BOOLEAN, reason STRING'
  ) AS x
FROM workspace.claims_pipeline.note_extractions

-- COMMAND ----------

SELECT
  count(*)                    AS notes,
  count_if(x.reason IS NULL)  AS unparseable_replies
FROM workspace.claims_pipeline.note_extractions_parsed

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Evaluate against the structured data
-- MAGIC `<=>` is the null-safe equals: null vs true counts as a mismatch instead of returning null.

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.claims_pipeline.note_answer_key AS
SELECT claim_id, hard_type
FROM read_files(
  '/Volumes/workspace/claims/raw/eval/notes_answer_key.csv',
  format => 'csv',
  header => true
)

-- COMMAND ----------

CREATE OR REPLACE TABLE workspace.claims_pipeline.note_extraction_eval AS
SELECT
  p.claim_id,
  p.note_text,
  k.hard_type,
  s.age             AS true_age,
  p.x.age           AS extracted_age,
  s.smoker          AS true_smoker,
  p.x.smoker        AS extracted_smoker,
  p.x.reason        AS extracted_reason,
  (p.x.age <=> s.age)        AS age_match,
  (p.x.smoker <=> s.smoker)  AS smoker_match
FROM workspace.claims_pipeline.note_extractions_parsed p
JOIN workspace.claims_pipeline.silver_claims s   ON p.claim_id = s.claim_id
JOIN workspace.claims_pipeline.note_answer_key k ON p.claim_id = k.claim_id

-- COMMAND ----------

-- Row counts per step: all four should be 80
SELECT 'note_extractions' AS step, count(*) AS row_count FROM workspace.claims_pipeline.note_extractions
UNION ALL
SELECT 'note_extractions_parsed', count(*) FROM workspace.claims_pipeline.note_extractions_parsed
UNION ALL
SELECT 'note_answer_key', count(*) FROM workspace.claims_pipeline.note_answer_key
UNION ALL
SELECT 'note_extraction_eval', count(*) FROM workspace.claims_pipeline.note_extraction_eval

-- COMMAND ----------

-- Overall match rate: the number to quote
SELECT
  count(*)                                            AS notes,
  round(100 * avg(CAST(age_match AS INT)), 1)         AS age_match_pct,
  round(100 * avg(CAST(smoker_match AS INT)), 1)      AS smoker_match_pct,
  round(100 * avg(CAST(age_match AND smoker_match AS INT)), 1) AS both_match_pct
FROM workspace.claims_pipeline.note_extraction_eval

-- COMMAND ----------

-- Match rate by kind of note: are the misses the notes made hard on purpose?
SELECT
  hard_type,
  count(*)                                            AS notes,
  round(100 * avg(CAST(age_match AS INT)), 1)         AS age_match_pct,
  round(100 * avg(CAST(smoker_match AS INT)), 1)      AS smoker_match_pct
FROM workspace.claims_pipeline.note_extraction_eval
GROUP BY hard_type
ORDER BY hard_type

-- COMMAND ----------

-- Every miss, to read through
SELECT hard_type, note_text, true_age, extracted_age, true_smoker, extracted_smoker
FROM workspace.claims_pipeline.note_extraction_eval
WHERE NOT (age_match AND smoker_match)
ORDER BY hard_type
