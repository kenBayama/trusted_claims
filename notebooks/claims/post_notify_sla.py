# Databricks notebook source
# MAGIC %md
# MAGIC # post_notify_sla -- Claims pipeline
# MAGIC Post task : notification SLA. S'execute TOUJOURS (run_if: ALL_DONE).
# MAGIC Echec Bronze, Silver ou Gold inclus -- jamais silencieux.
# MAGIC Phase 2 : logging JSON structure uniquement.
# MAGIC Phase 10 : notification reelle (Teams / email / PagerDuty).
# MAGIC standards.md S2 -- max_retries: 1

# COMMAND ----------

%pip install -e /Workspace/Repos/${user}/Trusted_Claims --quiet

# COMMAND ----------

dbutils.widgets.text("pipeline_run_id", "", "Pipeline Run ID")
dbutils.widgets.text("catalog",         "trusted_claims", "Catalog")
dbutils.widgets.text("status",          "SUCCESS",      "Pipeline status (SUCCESS|FAILED|PARTIAL)")

pipeline_run_id = dbutils.widgets.get("pipeline_run_id")
catalog         = dbutils.widgets.get("catalog")
status          = dbutils.widgets.get("status")

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO)

from trusted_claims.checks import notify_sla

notify_sla(
    domain="claims",
    status=status,
    details={
        "catalog": catalog,
        "tables": [
            f"{catalog}.claims_gold.claims_provisions",
            f"{catalog}.claims_gold.claims_daily_summary",
            f"{catalog}.claims_gold.open_claims_snapshot",
        ],
    },
    pipeline_run_id=pipeline_run_id,
)
