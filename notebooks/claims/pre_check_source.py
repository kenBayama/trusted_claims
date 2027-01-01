# Databricks notebook source
# MAGIC %md
# MAGIC # pre_check_source -- Claims pipeline
# MAGIC Pre task : verifie le Volume landing. max_retries: 2

# COMMAND ----------

dbutils.widgets.text("pipeline_run_id", "", "Pipeline Run ID")
dbutils.widgets.text("landing_path", "", "Volume landing")

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO)

from trusted_claims.checks import check_source

check_source(
    domain="claims",
    volume_path=dbutils.widgets.get("landing_path"),
    pipeline_run_id=dbutils.widgets.get("pipeline_run_id"),
)