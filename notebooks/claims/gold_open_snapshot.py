# Databricks notebook source
# MAGIC %md
# MAGIC # gold_open_snapshot -- Claims pipeline
# MAGIC Gold : snapshot des sinistres ouverts (provisionnement en cours).
# MAGIC Source : claims_silver.claims_cleaned
# MAGIC Sortie : claims_gold.open_claims_snapshot
# MAGIC standards.md S3 -- max_retries: 1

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

from trusted_claims.claims.gold import build_open_claims_snapshot
from trusted_claims.common import apply_uc_tags

df_silver   = spark.table(f"{catalog}.claims_silver.claims_cleaned")
df_snapshot = build_open_claims_snapshot(df_silver)

table_fqn = f"{catalog}.claims_gold.open_claims_snapshot"
(
    df_snapshot.write
               .format("delta")
               .mode("overwrite")
               .option("overwriteSchema", "true")
               .saveAsTable(table_fqn)
)

apply_uc_tags(spark, table_fqn, {
    "owner": "data-engineering", "domain": "claims",
    "layer": "gold", "sensitivity": "confidential", "sla": "T+1",
})

print(f"Gold open snapshot ecrite : {df_snapshot.count()} lignes")
