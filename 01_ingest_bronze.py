# Databricks notebook source
# MAGIC %md
# MAGIC # Day 1: ingest claims and notes into bronze with Auto Loader (parameterized)
# MAGIC
# MAGIC Parameters (job parameters when run as a job; defaults when run by hand):
# MAGIC - `catalog` (default `workspace`), `schema` (default `claims`): where the volume and tables live
# MAGIC - `llm_endpoint`: model serving endpoint for the `ai_query` check
# MAGIC
# MAGIC Safety rules in this notebook:
# MAGIC - every name parameter is validated against a strict pattern before it is used anywhere
# MAGIC - queries use the DataFrame API, not SQL strings; the only SQL is the two CREATE statements,
# MAGIC   which have no DataFrame equivalent and bind names through `IDENTIFIER(:name)`
# MAGIC
# MAGIC Upload `claims_part_N.csv` to `landing/claims/` and `claim_notes.jsonl` to `landing/notes/`, then run.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "claims")
dbutils.widgets.text("llm_endpoint", "databricks-meta-llama-3-3-70b-instruct")

NAME_PATTERN = re.compile(r"^[a-z][a-z0-9_]{0,62}$")       # lowercase letters, digits, underscore
ENDPOINT_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$")

def checked(value, pattern, what):
    if not pattern.match(value):
        raise ValueError(f"Invalid {what}: {value!r}")
    return value

catalog = checked(dbutils.widgets.get("catalog"), NAME_PATTERN, "catalog")
schema = checked(dbutils.widgets.get("schema"), NAME_PATTERN, "schema")
llm_endpoint = checked(dbutils.widgets.get("llm_endpoint"), ENDPOINT_PATTERN, "endpoint")

volume_path = f"/Volumes/{catalog}/{schema}/raw"   # safe: both parts passed the pattern above
print(f"catalog={catalog}  schema={schema}  volume={volume_path}")

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:name)", args={"name": f"{catalog}.{schema}"})
spark.sql("CREATE VOLUME IF NOT EXISTS IDENTIFIER(:name)", args={"name": f"{catalog}.{schema}.raw"})

dbutils.fs.mkdirs(f"{volume_path}/landing/claims")
dbutils.fs.mkdirs(f"{volume_path}/landing/notes")
display(dbutils.fs.ls(f"{volume_path}/landing"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## One ingestion function, used for both feeds
# MAGIC Bronze keeps everything as it arrived, including bad rows. Quality rules come in silver on Day 2.

# COMMAND ----------

from pyspark.sql.functions import col, current_timestamp

def ingest_to_bronze(source_folder, file_format, table_name, csv_header=False):
    """Auto Loader: load new files from landing/<source_folder> into <catalog>.<schema>.<table_name>."""
    reader = (spark.readStream
        .format("cloudFiles")                                        # Auto Loader
        .option("cloudFiles.format", file_format)
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation", f"{volume_path}/_schemas/{table_name}"))
    if csv_header:
        reader = reader.option("header", "true")

    query = (reader
        .load(f"{volume_path}/landing/{source_folder}")
        .withColumn("_source_file", col("_metadata.file_path"))
        .withColumn("_ingested_at", current_timestamp())
      .writeStream
        .option("checkpointLocation", f"{volume_path}/_checkpoints/{table_name}")
        .trigger(availableNow=True)                                  # load new files, then stop
        .toTable(f"{catalog}.{schema}.{table_name}"))
    query.awaitTermination()

# COMMAND ----------

ingest_to_bronze(source_folder="claims", file_format="csv", table_name="bronze_claims", csv_header=True)

(spark.table(f"{catalog}.{schema}.bronze_claims")
    .groupBy("_source_file")
    .count()
    .orderBy("_source_file")
    .display())

# COMMAND ----------

ingest_to_bronze(source_folder="notes", file_format="json", table_name="bronze_claim_notes")

spark.table(f"{catalog}.{schema}.bronze_claim_notes").limit(10).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check that the foundation model endpoint is reachable
# MAGIC `call_function` calls the SQL function `ai_query` from Python; the endpoint and prompt are plain values.

# COMMAND ----------

from pyspark.sql.functions import call_function, lit

test_prompt = 'Return only JSON with keys age (int) and smoker (bool): "Pt 52yo, current smoker, chest pain."'

(spark.range(1)
    .select(call_function("ai_query", lit(llm_endpoint), lit(test_prompt)).alias("reply"))
    .display())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checkpoint
# MAGIC Each run after a new upload adds one `STREAMING UPDATE` version with one file's worth of rows.

# COMMAND ----------

from delta.tables import DeltaTable

(DeltaTable.forName(spark, f"{catalog}.{schema}.bronze_claims")
    .history()
    .select("version", "timestamp", "operation", "operationMetrics.numOutputRows")
    .display())
