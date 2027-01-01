"""
Bronze layer - Claims domain
Ingestion des fichiers de sinistres par Auto Loader.

Source          : Volume landing (JSON)
Write mode      : append (Auto Loader, trigger availableNow, checkpoint dans un Volume UC)
Transformations : ajout de ingestion_timestamp et source_file
Expectations    : aucune ; les champs non conformes vont dans _rescued_data
Tags UC         : owner=data-engineering, domain=claims, layer=bronze, sensitivity=internal
SLA             : none (couche brute)
Owner           : data-engineering
"""

from __future__ import annotations

import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from trusted_claims.common import apply_uc_tags

logger = logging.getLogger(__name__)

RAW_SCHEMA = StructType(
    [
        StructField("claim_id", StringType(), True),
        StructField("policy_id", StringType(), True),
        StructField("incident_date", StringType(), True),
        StructField("report_date", StringType(), True),
        StructField("claim_amount", DoubleType(), True),
        StructField("claim_status", StringType(), True),
        StructField("claim_type", StringType(), True),
        StructField("customer_id", StringType(), True),
    ]
)

_TABLE = "claims_raw"
_UC_TAGS = {
    "owner": "data-engineering",
    "domain": "claims",
    "layer": "bronze",
    "sensitivity": "internal",
    "sla": "none",
}


def ingest(
    spark: SparkSession,
    catalog: str,
    bronze_schema: str,
    landing_path: str,
    checkpoint_path: str,
) -> None:
    """
    Ajoute a Bronze les fichiers du Volume landing pas encore ingeres.

    Args:
        spark           : SparkSession active
        catalog         : catalogue Unity Catalog
        bronze_schema   : schema Bronze
        landing_path    : chemin du Volume landing
        checkpoint_path : chemin du Volume des checkpoints
    """
    table_fqn = f"{catalog}.{bronze_schema}.{_TABLE}"
    query = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(RAW_SCHEMA)
        .load(landing_path)
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_file", F.col("_metadata.file_name"))
        .writeStream.option("checkpointLocation", f"{checkpoint_path}/bronze_claims")
        .trigger(availableNow=True)
        .toTable(table_fqn)
    )
    query.awaitTermination()
    apply_uc_tags(spark, table_fqn, _UC_TAGS)
    logger.info("Ingestion Bronze terminee : %s", table_fqn)
