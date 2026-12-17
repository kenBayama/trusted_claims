# Databricks notebook source
# MAGIC %md
# MAGIC # pre_validate_infra -- Claims pipeline
# MAGIC Pre task : verifie que les schemas UC claims_bronze/silver/gold existent.
# MAGIC standards.md S2 -- max_retries: 0

# COMMAND ----------

%pip install -e /Workspace/Repos/${user}/Trusted_Claims --quiet

# COMMAND ----------

dbutils.widgets.text("pipeline_run_id", "", "Pipeline Run ID")
dbutils.widgets.text("catalog",         "trusted_claims", "Catalog")
dbutils.widgets.text("env",             "dev",          "Environment")

pipeline_run_id = dbutils.widgets.get("pipeline_run_id")
catalog         = dbutils.widgets.get("catalog")
env             = dbutils.widgets.get("env")

# COMMAND ----------

from trusted_claims.checks import validate_infra

validate_infra(
    domain="claims",
    catalog=catalog,
    env=env,
    pipeline_run_id=pipeline_run_id,
)
