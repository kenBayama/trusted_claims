# Databricks notebook source
# MAGIC %md
# MAGIC # silver_transform -- Claims pipeline
# MAGIC Silver : nettoyage, deduplication, quarantaine.
# MAGIC Source : claims_bronze.claims_raw
# MAGIC Sortie : claims_silver.claims_cleaned + claims_silver.claims_quarantine
# MAGIC standards.md S3 -- max_retries: 1

# COMMAND ----------

dbutils.widgets.text("pipeline_run_id", "", "Pipeline Run ID")
dbutils.widgets.text("catalog",         "trusted_claims", "Catalog")
dbutils.widgets.text("bronze_schema",   "claims_bronze", "Schema Bronze")
dbutils.widgets.text("silver_schema",   "claims_silver", "Schema Silver")
dbutils.widgets.text("checkpoint_path", "", "Volume checkpoints")

pipeline_run_id = dbutils.widgets.get("pipeline_run_id")
catalog         = dbutils.widgets.get("catalog")
bronze_schema   = dbutils.widgets.get("bronze_schema")
silver_schema   = dbutils.widgets.get("silver_schema")
checkpoint_path = dbutils.widgets.get("checkpoint_path")

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO)

from trusted_claims.claims.silver import run as silver_run

silver_run(
    spark,
    catalog=catalog,
    bronze_schema=bronze_schema,
    silver_schema=silver_schema,
    checkpoint_path=checkpoint_path,
    pipeline_run_id=pipeline_run_id,
)
