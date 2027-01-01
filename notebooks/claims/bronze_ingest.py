# Databricks notebook source
# MAGIC %md
# MAGIC # bronze_ingest -- Claims pipeline
# MAGIC Auto Loader : Volume landing vers claims_raw (append). max_retries: 2

# COMMAND ----------

dbutils.widgets.text("catalog", "trusted_claims", "Catalog")
dbutils.widgets.text("bronze_schema", "claims_bronze", "Schema Bronze")
dbutils.widgets.text("landing_path", "", "Volume landing")
dbutils.widgets.text("checkpoint_path", "", "Volume checkpoints")

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO)

from trusted_claims.claims.bronze import ingest

ingest(
    spark,
    catalog=dbutils.widgets.get("catalog"),
    bronze_schema=dbutils.widgets.get("bronze_schema"),
    landing_path=dbutils.widgets.get("landing_path"),
    checkpoint_path=dbutils.widgets.get("checkpoint_path"),
)