# Databricks notebook source
# MAGIC %md
# MAGIC # pre_check_source -- Claims pipeline
# MAGIC Pre task : verifie que la table Bronze est accessible et non vide.
# MAGIC standards.md S2 -- max_retries: 2

# COMMAND ----------

dbutils.widgets.text("pipeline_run_id", "", "Pipeline Run ID")
dbutils.widgets.text("catalog",         "trusted_claims", "Catalog")
dbutils.widgets.text("bronze_schema",   "claims_bronze", "Schema Bronze")
dbutils.widgets.text("silver_schema",   "claims_silver", "Schema Silver")
dbutils.widgets.text("gold_schema",     "claims_gold",   "Schema Gold")
dbutils.widgets.text("env",             "dev",          "Environment")

pipeline_run_id = dbutils.widgets.get("pipeline_run_id")
catalog         = dbutils.widgets.get("catalog")
bronze_schema   = dbutils.widgets.get("bronze_schema")
silver_schema   = dbutils.widgets.get("silver_schema")
gold_schema     = dbutils.widgets.get("gold_schema")
env             = dbutils.widgets.get("env")

# COMMAND ----------

from trusted_claims.checks import check_source

check_source(
    domain="claims",
    catalog=catalog,
    volume_path=f"/Volumes/{catalog}/{bronze_schema}/landing",
    pipeline_run_id=pipeline_run_id,
    bronze_schema=bronze_schema,
)
