# Databricks notebook source
# MAGIC %md
# MAGIC # pre_check_source -- Claims pipeline
# MAGIC Pre task : verifie que la table Bronze est accessible et non vide.
# MAGIC standards.md S2 -- max_retries: 2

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

from trusted_claims.checks import check_source

check_source(
    domain="claims",
    catalog=catalog,
    volume_path=f"/Volumes/{catalog}/claims_bronze/landing",
    pipeline_run_id=pipeline_run_id,
)
