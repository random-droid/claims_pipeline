# Databricks notebook source
# MAGIC %md
# MAGIC # Day 1: ingest claims and notes into bronze with Auto Loader
# MAGIC
# MAGIC Import this file into your workspace (Workspace → Import), attach serverless compute, run top to bottom.
# MAGIC
# MAGIC 1. Run cells 1–2 to create the schema and volume.
# MAGIC 2. Upload `claims_part_1.csv` and `claim_notes.jsonl` into `.../landing/claims/` and `.../landing/notes/`
# MAGIC    (Catalog Explorer → the volume → Upload).
# MAGIC 3. Run the ingest cells. Upload `claims_part_2.csv`, rerun, and watch only the new file get picked up.
# MAGIC
# MAGIC All notes are **synthetic**. Don't put `notes_answer_key.csv` in the volume; it's for the Day 3 analysis only.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")   # Free Edition ships with a `workspace` catalog
dbutils.widgets.text("schema", "claims")
dbutils.widgets.text("llm_endpoint", "databricks-meta-llama-3-3-70b-instruct")  # check Serving → Endpoints

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
base = f"/Volumes/{catalog}/{schema}/raw"

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.raw")
for d in ["landing/claims", "landing/notes", "_checkpoints", "_schemas"]:
    dbutils.fs.mkdirs(f"{base}/{d}")
display(dbutils.fs.ls(f"{base}/landing"))

# COMMAND ----------

# MAGIC %md ## Bronze: structured claims (CSV)
# MAGIC Bronze keeps everything as it arrived, including bad rows; quality rules come in silver on Day 2.

# COMMAND ----------

from pyspark.sql import functions as F

def autoload(fmt, src, table, extra_opts=None):
    opts = {
        "cloudFiles.format": fmt,
        "cloudFiles.schemaLocation": f"{base}/_schemas/{table}",
        "cloudFiles.inferColumnTypes": "true",
        **(extra_opts or {}),
    }
    q = (spark.readStream.format("cloudFiles").options(**opts).load(f"{base}/landing/{src}")
         .withColumn("_source_file", F.col("_metadata.file_path"))
         .withColumn("_ingested_at", F.current_timestamp())
         .writeStream
         .option("checkpointLocation", f"{base}/_checkpoints/{table}")
         .trigger(availableNow=True)          # serverless: no processing-time triggers
         .toTable(f"{catalog}.{schema}.{table}"))
    q.awaitTermination()
    return q

autoload("csv", "claims", "bronze_claims", {"header": "true"})

# COMMAND ----------

display(spark.sql(f"""
  SELECT _source_file, count(*) AS rows
  FROM {catalog}.{schema}.bronze_claims GROUP BY _source_file ORDER BY _source_file
"""))

# COMMAND ----------

# MAGIC %md ## Bronze: claim notes (JSONL)

# COMMAND ----------

autoload("json", "notes", "bronze_claim_notes")
display(spark.table(f"{catalog}.{schema}.bronze_claim_notes").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check that a foundation model endpoint is reachable
# MAGIC If this fails, Day 3 uses the fallback: call an external LLM API from a notebook and keep the match-rate step.
# MAGIC Copy the error text into your build log either way.

# COMMAND ----------

endpoint = dbutils.widgets.get("llm_endpoint")
display(spark.sql(f"""
  SELECT ai_query('{endpoint}',
    'Return only JSON with keys age (int) and smoker (bool): "Pt 52yo, current smoker, chest pain."'
  ) AS reply
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checkpoint
# MAGIC - `bronze_claims` row count grows by exactly one file's worth each time you upload a part and rerun.
# MAGIC - `DESCRIBE HISTORY` shows one streaming update per run.

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {catalog}.{schema}.bronze_claims").select("version", "timestamp", "operation", "operationMetrics"))
