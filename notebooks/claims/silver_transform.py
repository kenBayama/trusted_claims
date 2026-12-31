# Databricks notebook source
# MAGIC %md
# MAGIC # silver_transform -- Claims pipeline
# MAGIC Silver : nettoyage, deduplication, quarantaine.
# MAGIC Source : claims_bronze.claims_raw
# MAGIC Sortie : claims_silver.claims_cleaned + claims_silver.claims_quarantine
# MAGIC standards.md S3 -- max_retries: 1

# COMMAND ----------

%pip install -e /Workspace/Repos/${user}/Trusted_Claims --quiet

# COMMAND ----------

dbutils.widgets.text("pipeline_run_id", "", "Pipeline Run ID")
dbutils.widgets.text("catalog",         "trusted_claims", "Catalog")

pipeline_run_id = dbutils.widgets.get("pipeline_run_id")
catalog         = dbutils.widgets.get("catalog")

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO)

from trusted_claims.claims.silver import run as silver_run

silver_run(spark, catalog=catalog)
