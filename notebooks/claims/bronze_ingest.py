# Databricks notebook source
# MAGIC %md
# MAGIC # bronze_ingest -- Claims pipeline
# MAGIC Ingestion Bronze : generation synthetique + ecriture Delta (overwrite, Phase 2).
# MAGIC Phase 3+ : remplacer par Auto Loader (cloudFiles) depuis UC Volume.
# MAGIC standards.md S3 -- max_retries: 2

# COMMAND ----------



dbutils.widgets.text("pipeline_run_id", "", "Pipeline Run ID")
dbutils.widgets.text("catalog",         "trusted_claims", "Catalog")
dbutils.widgets.text("bronze_schema",   "claims_bronze",  "Schema Bronze")
dbutils.widgets.text("n_rows",          "2000",         "Nombre de lignes synthetiques")

pipeline_run_id = dbutils.widgets.get("pipeline_run_id")
catalog         = dbutils.widgets.get("catalog")
bronze_schema   = dbutils.widgets.get("bronze_schema")
n_rows          = int(dbutils.widgets.get("n_rows"))

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO)

from trusted_claims.claims.bronze import run as bronze_run

bronze_run(spark, catalog=catalog,bronze_schema=bronze_schema, n_rows=n_rows)
