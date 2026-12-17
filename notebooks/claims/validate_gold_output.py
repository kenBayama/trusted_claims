# Databricks notebook source
# MAGIC %md
# MAGIC # validate_gold_output -- Claims pipeline
# MAGIC Post task : controles statistiques sur les tables Gold claims.
# MAGIC S'execute apres toutes les tasks Gold (ALL_SUCCESS).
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

from trusted_claims.checks import validate_gold_quality

# claims_provisions
validate_gold_quality(
    domain="claims",
    catalog=catalog,
    table=f"{catalog}.claims_gold.claims_provisions",
    checks=[
        {"min_rows": 1},
        {"column": "claim_count",  "not_null": True, "min_val": 0},
        {"column": "total_amount", "not_null": True, "min_val": 0},
        {"column": "gold_load_timestamp", "not_null": True},
    ],
    pipeline_run_id=pipeline_run_id,
)

# claims_daily_summary
validate_gold_quality(
    domain="claims",
    catalog=catalog,
    table=f"{catalog}.claims_gold.claims_daily_summary",
    checks=[
        {"min_rows": 1},
        {"column": "claim_count",  "not_null": True, "min_val": 0},
        {"column": "total_amount", "not_null": True, "min_val": 0},
    ],
    pipeline_run_id=pipeline_run_id,
)

print("Controles Gold OK")
