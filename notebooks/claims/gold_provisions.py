# Databricks notebook source
# MAGIC %md
# MAGIC # gold_provisions -- Claims pipeline
# MAGIC Gold : agregats de provisionnement par type et statut de sinistre.
# MAGIC Source : claims_silver.claims_cleaned
# MAGIC Sortie : claims_gold.claims_provisions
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

from pyspark.sql import functions as F
from trusted_claims.claims.gold import build_provisions, write_gold
from trusted_claims.common import apply_uc_tags

spark_table = f"{catalog}.claims_silver.claims_cleaned"
df_silver   = spark.table(spark_table)
df_prov     = build_provisions(df_silver)

table_fqn = f"{catalog}.claims_gold.claims_provisions"
(
    df_prov.write
           .format("delta")
           .mode("overwrite")
           .option("overwriteSchema", "true")
           .saveAsTable(table_fqn)
)

apply_uc_tags(spark, table_fqn, {
    "owner": "data-engineering", "domain": "claims",
    "layer": "gold", "sensitivity": "confidential", "sla": "T+1",
})

print(f"Gold provisions ecrite : {df_prov.count()} lignes")
