# Databricks notebook source
# MAGIC %md
# MAGIC # validate_gold_output -- Claims pipeline
# MAGIC Post task : controles statistiques sur les tables Gold claims.
# MAGIC S'execute apres toutes les tasks Gold (ALL_SUCCESS).
# MAGIC standards.md S2 / S4 -- max_retries: 0

# COMMAND ----------

dbutils.widgets.text("pipeline_run_id", "", "Pipeline Run ID")
dbutils.widgets.text("catalog",         "trusted_claims", "Catalog")
dbutils.widgets.text("gold_schema",     "claims_gold",   "Schema Gold")

pipeline_run_id = dbutils.widgets.get("pipeline_run_id")
catalog         = dbutils.widgets.get("catalog")
gold_schema     = dbutils.widgets.get("gold_schema")

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO)

from trusted_claims.claims.gold import validate_gold_output

validate_gold_output(catalog, gold_schema, pipeline_run_id)

print("Controles Gold OK")
