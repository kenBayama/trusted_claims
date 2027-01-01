# Databricks notebook source
# MAGIC %md
# MAGIC # pre_validate_infra -- Claims pipeline
# MAGIC Pre task : verifie que les schemas UC claims_bronze/silver/gold existent.
# MAGIC standards.md S2 -- max_retries: 0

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

from trusted_claims.checks import validate_infra

validate_infra(
    domain="claims",
    catalog=catalog,
    env=env,
    pipeline_run_id=pipeline_run_id,
    schemas=[bronze_schema, silver_schema, gold_schema],
)
