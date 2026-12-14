# Databricks notebook source
# MAGIC %md
# MAGIC # Day 1: ingest claims and notes into bronze with Auto Loader
# MAGIC
# MAGIC Names used throughout (Unity Catalog's three levels, catalog.schema.object):
# MAGIC - catalog `workspace` (comes with Free Edition)
# MAGIC - schema `claims`
# MAGIC - volume `raw`, at `/Volumes/workspace/claims/raw`
# MAGIC
# MAGIC Upload `claims_part_1.csv` to `landing/claims/` and `claim_notes.jsonl` to `landing/notes/`, then run the cells.
# MAGIC Upload the next claims part and rerun to see only the new file get picked up.
# MAGIC All notes are **synthetic**. Don't upload `notes_answer_key.csv`; it's for Day 3.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.claims;
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.claims.raw;

# COMMAND ----------

dbutils.fs.mkdirs("/Volumes/workspace/claims/raw/landing/claims")
dbutils.fs.mkdirs("/Volumes/workspace/claims/raw/landing/notes")
display(dbutils.fs.ls("/Volumes/workspace/claims/raw/landing"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze: structured claims (CSV)
# MAGIC Bronze keeps everything as it arrived, including bad rows. Quality rules come in silver on Day 2.

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp

query = (spark.readStream
    .format("cloudFiles")                                   # Auto Loader
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaLocation", "/Volumes/workspace/claims/raw/_schemas/bronze_claims")
    .load("/Volumes/workspace/claims/raw/landing/claims")
    .withColumn("_source_file", col("_metadata.file_path"))
    .withColumn("_ingested_at", current_timestamp())
  .writeStream
    .option("checkpointLocation", "/Volumes/workspace/claims/raw/_checkpoints/bronze_claims")
    .trigger(availableNow=True)                             # process new files, then stop
    .toTable("workspace.claims.bronze_claims"))

query.awaitTermination()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT _source_file, count(*) AS rows
# MAGIC FROM workspace.claims.bronze_claims
# MAGIC GROUP BY _source_file
# MAGIC ORDER BY _source_file

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze: claim notes (JSONL)

# COMMAND ----------

query = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.inferColumnTypes", "true")
    .option("cloudFiles.schemaLocation", "/Volumes/workspace/claims/raw/_schemas/bronze_claim_notes")
    .load("/Volumes/workspace/claims/raw/landing/notes")
    .withColumn("_source_file", col("_metadata.file_path"))
    .withColumn("_ingested_at", current_timestamp())
  .writeStream
    .option("checkpointLocation", "/Volumes/workspace/claims/raw/_checkpoints/bronze_claim_notes")
    .trigger(availableNow=True)
    .toTable("workspace.claims.bronze_claim_notes"))

query.awaitTermination()

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.claims.bronze_claim_notes LIMIT 10

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check that a foundation model endpoint is reachable
# MAGIC If this fails, check the endpoint name under **Serving** in the sidebar and paste it below.
# MAGIC If no endpoint works, Day 3 uses the fallback (an external LLM API). Note the error in your build log.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ai_query(
# MAGIC   'databricks-meta-llama-3-3-70b-instruct',
# MAGIC   'Return only JSON with keys age (int) and smoker (bool): "Pt 52yo, current smoker, chest pain."'
# MAGIC ) AS reply

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checkpoint
# MAGIC Each run after a new upload should add one `STREAMING UPDATE` version with one file's worth of rows.

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.claims.bronze_claims
