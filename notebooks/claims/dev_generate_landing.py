# Databricks notebook source
# MAGIC %md
# MAGIC # dev_generate_landing (dev uniquement)
# MAGIC Depose un nouveau lot de sinistres synthetiques dans le Volume landing.

# COMMAND ----------

dbutils.widgets.text("landing_path", "", "Volume landing")

# COMMAND ----------

import logging
logging.basicConfig(level=logging.INFO)

from trusted_claims.claims.data_generator import write_next_batch

write_next_batch(dbutils.widgets.get("landing_path"))