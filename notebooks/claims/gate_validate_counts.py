# Databricks notebook source
# MAGIC %md
# MAGIC # gate_validate_counts -- Claims pipeline
# MAGIC Gate task : verifie l'equation bronze == silver + quarantine.
# MAGIC Echec = annulation automatique des tasks Gold dependantes.
# MAGIC standards.md S2 / S4 -- max_retries: 0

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

from trusted_claims.checks import validate_counts

validate_counts(
    domain="claims",
    catalog=catalog,
    bronze_table=f"{catalog}.claims_bronze.claims_raw",
    silver_table=f"{catalog}.claims_silver.claims_cleaned",
    quarantine_table=f"{catalog}.claims_silver.claims_quarantine",
    pipeline_run_id=pipeline_run_id,
)
