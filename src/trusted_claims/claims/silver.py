"""
Silver layer – Claims domain
Nettoyage, typage, déduplication et quarantaine des sinistres.

Source          : bronze_claims.claims_raw
Transformations : filtrage, standardisation (casse/trim/dates), déduplication par claim_id (keep latest)
Qualité         : rejet vers claims_quarantine avec rejection_reason explicite
Expectations    : claim_id NOT NULL | 0 < claim_amount < 100 000 | incident_date NOT NULL
Tags UC         : owner=data-engineering, domain=claims, layer=silver, sensitivity=internal
SLA             : none (couche intermédiaire)
Owner           : data-engineering
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from trusted_claims.common import apply_uc_tags

logger = logging.getLogger(__name__)

# Seuils de validation métier
AMOUNT_MIN: float = 0.0
AMOUNT_MAX: float = 100_000.0

# Tags Unity Catalog (standards.md §6)
_UC_TAGS_CLEANED = {
    "owner": "data-engineering",
    "domain": "claims",
    "layer": "silver",
    "sensitivity": "internal",
    "sla": "none",
}
_UC_TAGS_QUARANTINE = {
    "owner": "data-engineering",
    "domain": "claims",
    "layer": "silver",
    "sensitivity": "internal",
    "sla": "none",
}


# ── Fonctions internes ────────────────────────────────────────────────────────


def _filter_valid(df: DataFrame) -> DataFrame:
    """Retourne uniquement les enregistrements valides selon les règles métier."""
    return df.filter(
        F.col("claim_id").isNotNull()
        & F.col("claim_amount").isNotNull()
        & (F.col("claim_amount") > AMOUNT_MIN)
        & (F.col("claim_amount") < AMOUNT_MAX)
        & F.col("incident_date").isNotNull()
    )


def _filter_invalid(df: DataFrame) -> DataFrame:
    """Retourne uniquement les enregistrements invalides selon les règles métier."""
    return df.filter(
        F.col("claim_id").isNull()
        | F.col("claim_amount").isNull()
        | (F.col("claim_amount") <= AMOUNT_MIN)
        | (F.col("claim_amount") >= AMOUNT_MAX)
        | F.col("incident_date").isNull()
    )


def _standardize_fields(df: DataFrame) -> DataFrame:
    """Standardise les champs : casse, trim, typage des dates."""
    return (
        df.withColumn("claim_status", F.lower(F.trim(F.col("claim_status"))))
        .withColumn("claim_type", F.lower(F.trim(F.col("claim_type"))))
        .withColumn("incident_date", F.to_date(F.col("incident_date")))
        .withColumn("report_date", F.to_date(F.col("report_date")))
    )


def _deduplicate(df: DataFrame) -> DataFrame:
    """Déduplique par claim_id en conservant l'enregistrement le plus récent."""
    window = Window.partitionBy("claim_id").orderBy(F.col("ingestion_timestamp").desc())
    return df.withColumn("_rn", F.row_number().over(window)).filter(F.col("_rn") == 1).drop("_rn")


# ── Fonctions publiques ───────────────────────────────────────────────────────


def clean_claims(df: DataFrame) -> DataFrame:
    """
    Applique les règles Silver sur un DataFrame Bronze :
    1. Filtre les enregistrements valides
    2. Standardise les champs (casse, trim, cast des dates)
    3. Déduplique par claim_id (conserve le plus récent)

    Args:
        df : DataFrame Bronze brut

    Returns:
        DataFrame Silver nettoyé
    """
    return _deduplicate(_standardize_fields(_filter_valid(df)))


def build_quarantine(df: DataFrame) -> DataFrame:
    """
    Construit la table de quarantaine à partir du DataFrame Bronze :
    - Enregistrements invalides (montant null/négatif/aberrant, claim_id null, date null)
    - Toutes les occurrences de claim_id dupliqués

    Args:
        df : DataFrame Bronze brut

    Returns:
        DataFrame de quarantaine avec colonne rejection_reason
    """
    # Enregistrements avec au moins un champ invalide
    df_invalid = _filter_invalid(df)

    # Toutes les occurrences de claim_id dupliqués
    dup_ids = (
        df.groupBy("claim_id")
        .agg(F.count("*").alias("_cnt"))
        .filter(F.col("_cnt") > 1)
        .select("claim_id")
    )
    df_dups = df.join(F.broadcast(dup_ids), on="claim_id", how="inner")

    # Union (sans doublons entre les deux sous-ensembles)
    df_quarantine = df_invalid.unionByName(df_dups).distinct()

    # Classification du motif de rejet
    df_quarantine = df_quarantine.withColumn(
        "rejection_reason",
        F.when(F.col("claim_id").isNull(), F.lit("missing_claim_id"))
        .when(
            F.col("claim_amount").isNull()
            | (F.col("claim_amount") <= AMOUNT_MIN)
            | (F.col("claim_amount") >= AMOUNT_MAX),
            F.lit("invalid_amount"),
        )
        .when(F.col("incident_date").isNull(), F.lit("missing_date"))
        .otherwise(F.lit("duplicate_claim_id")),
    )

    return df_quarantine


def write_silver(
    spark: SparkSession,
    df_clean: DataFrame,
    df_quarantine: DataFrame,
    catalog: str = "trusted_claims",
    silver_schema: str = "claims_silver",
) -> None:
    """
    Écrit les DataFrames Silver dans Unity Catalog et applique les tags UC (idempotent).

    Args:
        spark         : SparkSession active
        df_clean      : DataFrame nettoyé → silver_claims.claims_cleaned
        df_quarantine : DataFrame de quarantaine → silver_claims.claims_quarantine
        catalog       : Nom du catalogue Unity Catalog
        silver_schema : Nom du schéma Silver
    """
    table_configs = [
        (df_clean, "claims_cleaned", _UC_TAGS_CLEANED),
        (df_quarantine, "claims_quarantine", _UC_TAGS_QUARANTINE),
    ]
    for df_out, table_name, tags in table_configs:
        table_fqn = f"{catalog}.{silver_schema}.{table_name}"
        (
            df_out.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(table_fqn)
        )
        apply_uc_tags(spark, table_fqn, tags)
        logger.info("Silver table écrite et taguée : %s", table_fqn)


def run(
    spark: SparkSession,
    catalog: str = "trusted_claims",
    bronze_schema: str = "claims_bronze",
    silver_schema: str = "claims_silver",
) -> tuple[DataFrame, DataFrame]:
    """
    Point d'entrée du pipeline Silver – Claims.

    Args:
        spark   : SparkSession active
        catalog : Nom du catalogue Unity Catalog
        bronze_schema : Nom du schéma Bronze (source)
        silver_schema : Nom du schéma Silver (cible)

    Returns:
        Tuple (df_clean, df_quarantine)
    """
    logger.info("Démarrage pipeline Silver – Claims (catalog=%s)", catalog)
    df_bronze = spark.table(f"{catalog}.{bronze_schema}.claims_raw")
    df_clean = clean_claims(df_bronze)
    df_quarantine = build_quarantine(df_bronze)
    write_silver(spark, df_clean, df_quarantine, catalog, silver_schema)
    logger.info("Pipeline Silver terminé")
    return df_clean, df_quarantine
