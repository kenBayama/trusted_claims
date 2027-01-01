# Databricks notebook source
# MAGIC %md
# MAGIC # post_notify_sla -- Claims pipeline
# MAGIC Post task : notification SLA. S'execute TOUJOURS (run_if: ALL_DONE).
# MAGIC Echec Bronze, Silver ou Gold inclus -- jamais silencieux.
# MAGIC Phase 2 : logging JSON structure uniquement.
# MAGIC Echoue si une task precedente a echoue : le run passe en Failed (email on_failure).
# MAGIC Phase 10 : notification reelle (Teams / email / PagerDuty).
# MAGIC standards.md S2 -- max_retries: 1

# COMMAND ----------

dbutils.widgets.text("pipeline_run_id", "", "Pipeline Run ID")
dbutils.widgets.text("catalog",         "trusted_claims", "Catalog")
dbutils.widgets.text("gold_schema",     "claims_gold",   "Schema Gold")

TASKS = [
    "pre_check_source",
    "pre_validate_infra",
    "bronze_ingest",
    "silver_transform",
    "validate_silver",
    "gold_provisions",
    "gold_daily_summary",
    "gold_open_snapshot",
    "validate_gold_output",
]
for task in TASKS:
    dbutils.widgets.text(f"state_{task}", "", f"Etat {task}")

pipeline_run_id = dbutils.widgets.get("pipeline_run_id")
catalog         = dbutils.widgets.get("catalog")
gold_schema     = dbutils.widgets.get("gold_schema")
task_states     = {task: dbutils.widgets.get(f"state_{task}") for task in TASKS}

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO)

from trusted_claims.checks import report_pipeline_status

report_pipeline_status(
    domain="claims",
    task_states=task_states,
    details={
        "catalog": catalog,
        "tables": [
            f"{catalog}.{gold_schema}.claims_provisions",
            f"{catalog}.{gold_schema}.claims_daily_summary",
            f"{catalog}.{gold_schema}.open_claims_snapshot",
        ],
    },
    pipeline_run_id=pipeline_run_id,
)
