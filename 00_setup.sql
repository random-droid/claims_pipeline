-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Setup: run once, before the pipeline in `02_pipeline.sql`
-- MAGIC Creates the schema for the pipeline's tables.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.claims_pipeline

-- COMMAND ----------

-- claims_pipeline should be in this list
SHOW SCHEMAS IN workspace
