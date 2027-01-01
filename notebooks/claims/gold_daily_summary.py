# Databricks notebook source
# MAGIC %md
# MAGIC # gold_daily_summary -- Claims pipeline
# MAGIC Gold : synthese quotidienne des sinistres par date et type.
# MAGIC Source : claims_silver.claims_cleaned
# MAGIC Sortie : claims_gold.claims_daily_summary
# MAGIC standards.md S3 -- max_retries: 1

# COMMAND ----------

dbutils.widgets.text("pipeline_run_id", "", "Pipeline Run ID")
dbutils.widgets.text("catalog",         "trusted_claims", "Catalog")
dbutils.widgets.text("silver_schema",   "claims_silver", "Schema Silver")
dbutils.widgets.text("gold_schema",     "claims_gold",   "Schema Gold")

pipeline_run_id = dbutils.widgets.get("pipeline_run_id")
catalog         = dbutils.widgets.get("catalog")
silver_schema   = dbutils.widgets.get("silver_schema")
gold_schema     = dbutils.widgets.get("gold_schema")

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO)

from trusted_claims.claims.gold import build_daily_summary
from trusted_claims.common import apply_uc_tags

df_silver = spark.table(f"{catalog}.{silver_schema}.claims_cleaned")
df_daily  = build_daily_summary(df_silver)

table_fqn = f"{catalog}.{gold_schema}.claims_daily_summary"
(
    df_daily.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(table_fqn)
)

apply_uc_tags(spark, table_fqn, {
    "owner": "data-engineering", "domain": "claims",
    "layer": "gold", "sensitivity": "confidential", "sla": "T+1",
})

print(f"Gold daily summary ecrite : {df_daily.count()} lignes")
