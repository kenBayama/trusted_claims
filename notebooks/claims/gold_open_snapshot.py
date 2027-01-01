# Databricks notebook source
# MAGIC %md
# MAGIC # gold_open_snapshot -- Claims pipeline
# MAGIC Gold : snapshot des sinistres ouverts (provisionnement en cours).
# MAGIC Source : claims_silver.claims_cleaned
# MAGIC Sortie : claims_gold.open_claims_snapshot
# MAGIC standards.md S3 -- max_retries: 1

# COMMAND ----------

dbutils.widgets.text("pipeline_run_id", "", "Pipeline Run ID")
dbutils.widgets.text("catalog",         "trusted_claims", "Catalog")
dbutils.widgets.text("silver_schema",   "claims_silver", "Schema Silver")
dbutils.widgets.text("gold_schema",     "claims_gold",   "Schema Gold")

pipeline_run_id = dbutils.widgets.get("pipeline_run_id")
catalog         = dbutils.widgets.get("catalog")
silver_schema   = dbutils.widgets.get("silver_schema")
gold_schema     = dbutils.widgets.get("gold_schema")

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO)

from trusted_claims.claims.gold import run_open_snapshot

n_rows = run_open_snapshot(spark, catalog, silver_schema, gold_schema)

print(f"Gold open snapshot ecrite : {n_rows} lignes")
