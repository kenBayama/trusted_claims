"""
Bronze layer – Claims domain
Ingestion brute des données de sinistres (données synthétiques).

Source          : génération synthétique reproductible (seed=42)
Transformations : ajout des métadonnées d'ingestion (ingestion_timestamp, source_file)
Qualité         : problèmes volontaires – doublons, nulls, montants négatifs et aberrants
Expectations    : aucune (couche brute – ingestion as-is)
Tags UC         : owner=data-engineering, domain=claims, layer=bronze, sensitivity=internal
SLA             : none (couche brute)
Owner           : data-engineering
"""

from __future__ import annotations

from datetime import datetime, timedelta
import logging
import random

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from trusted_claims.common import apply_uc_tags

logger = logging.getLogger(__name__)

# Schéma brut (sans métadonnées d'ingestion)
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

_CLAIM_STATUSES = ["open", "closed", "pending", "OPEN", None]
_CLAIM_TYPES = ["auto", "habitation", "sante", "other", None]

_SCHEMA = "claims_bronze"
_TABLE = "claims_raw"

_UC_TAGS = {
    "owner": "data-engineering",
    "domain": "claims",
    "layer": "bronze",
    "sensitivity": "internal",
    "sla": "none",
}


def generate_synthetic_claims(
    spark: SparkSession,
    n_rows: int = 2000,
    seed: int = 42,
) -> DataFrame:
    """
    Génère un dataset synthétique de sinistres avec problèmes de qualité volontaires :
    - Doublons        : claim_id dupliqué tous les 50 enregistrements
    - Nulls           : claim_amount null tous les 30 enregistrements
    - Montants négatifs  : tous les 40 enregistrements (i % 40, non couvert par % 30)
    - Montants aberrants : tous les 7 enregistrements non couverts par % 30 ou % 40 (i % 7)
    - Statuts/types      : casse mixte, valeurs None aléatoires

    Args:
        spark  : SparkSession active
        n_rows : Nombre de lignes à générer (défaut : 2000)
        seed   : Graine aléatoire pour la reproductibilité (défaut : 42)

    Returns:
        DataFrame Bronze avec métadonnées d'ingestion
    """
    random.seed(seed)
    data = []

    for i in range(n_rows):
        claim_id = f"CLM{100000 + i}"

        # Doublons volontaires : CLM(i-1) réapparaît
        if i % 50 == 0 and i > 0:
            claim_id = f"CLM{100000 + i - 1}"

        policy_id = f"POL{random.randint(1000, 9999)}"
        incident_dt = datetime(2024, 1, 1) + timedelta(days=random.randint(0, 600))
        report_dt = incident_dt + timedelta(days=random.randint(0, 30))

        claim_amount: float | None = round(random.uniform(100, 50000), 2)
        if i % 30 == 0:
            claim_amount = None  # montant null
        elif i % 40 == 0:
            claim_amount = -abs(claim_amount or 0.0)  # montant négatif
        elif i % 7 == 0:
            claim_amount = 999_999.99  # montant aberrant (hors seuil métier)

        claim_status = random.choice(_CLAIM_STATUSES)
        claim_type = random.choice(_CLAIM_TYPES)

        data.append(
            (
                claim_id,
                policy_id,
                incident_dt.strftime("%Y-%m-%d"),
                report_dt.strftime("%Y-%m-%d"),
                claim_amount,
                claim_status,
                claim_type,
                f"CUST{random.randint(10000, 99999)}",
            )
        )

    df = spark.createDataFrame(data, RAW_SCHEMA)

    # Métadonnées d'ingestion
    df = df.withColumn("ingestion_timestamp", F.current_timestamp()).withColumn(
        "source_file", F.lit("synthetic_claims_v1")
    )

    return df


def write_bronze(
    spark: SparkSession,
    df: DataFrame,
    catalog: str = "trusted_claims",
    bronze_schema: str = _SCHEMA,

) -> None:
    """
    Écrit le DataFrame Bronze dans Unity Catalog et applique les tags UC (idempotent).

    Args:
        spark   : SparkSession active
        df      : DataFrame à écrire
        catalog : Nom du catalogue Unity Catalog (défaut : trusted_claims)
        bronze_schema : Nom du schéma Bronze (défaut : claims_bronze)
    """
    table_fqn = f"{catalog}.{bronze_schema}.{_TABLE}"
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_fqn)
    )
    apply_uc_tags(spark, table_fqn, _UC_TAGS)
    logger.info("Bronze table écrite et taguée : %s", table_fqn)


def run(
    spark: SparkSession,
    catalog: str = "trusted_claims",
    bronze_schema: str = _SCHEMA,
    n_rows: int = 2000,
) -> DataFrame:
    """
    Point d'entrée du pipeline Bronze – Claims.

    Args:
        spark   : SparkSession active
        catalog : Nom du catalogue Unity Catalog
        bronze_schema : Nom du schéma Bronze
        n_rows  : Nombre de lignes synthétiques à générer

    Returns:
        DataFrame Bronze ingéré
    """
    logger.info("Démarrage pipeline Bronze – Claims (catalog=%s, n_rows=%d)", catalog, n_rows)
    df = generate_synthetic_claims(spark, n_rows)
    write_bronze(spark, df, catalog, bronze_schema)
    logger.info("Pipeline Bronze terminé – %d lignes ingérées", n_rows)
    return df
