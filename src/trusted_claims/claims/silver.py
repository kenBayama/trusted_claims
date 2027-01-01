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


def _standardize_fields(df: DataFrame) -> DataFrame:
    """Standardise les champs : casse, trim, typage des dates."""
    return (
        df.withColumn("claim_status", F.lower(F.trim(F.col("claim_status"))))
        .withColumn("claim_type", F.lower(F.trim(F.col("claim_type"))))
        .withColumn("incident_date", F.to_date(F.col("incident_date")))
        .withColumn("report_date", F.to_date(F.col("report_date")))
    )


def _classify(df: DataFrame) -> DataFrame:
    """
    Ajoute rejection_reason à chaque ligne Bronze (null = ligne destinée à Silver).

    Source unique de la répartition : une ligne va soit dans Silver, soit en
    quarantaine, jamais dans les deux.

    Parmi les lignes valides d'un même claim_id, la plus récente est conservée.
    À ingestion_timestamp égal (cas d'un même batch), le départage se fait sur
    source_file, report_date puis sur les autres colonnes, pour un résultat
    reproductible.
    """
    field_reason = (
        F.when(F.col("claim_id").isNull(), F.lit("missing_claim_id"))
        .when(
            F.col("claim_amount").isNull()
            | (F.col("claim_amount") <= AMOUNT_MIN)
            | (F.col("claim_amount") >= AMOUNT_MAX),
            F.lit("invalid_amount"),
        )
        .when(F.col("incident_date").isNull(), F.lit("missing_date"))
    )

    priority = ["ingestion_timestamp", "source_file", "report_date"]
    tie_breakers = priority + sorted(set(df.columns) - {"claim_id", *priority})
    # Partition par validité : une ligne invalide, même plus récente,
    # n'évince pas une ligne valide.
    window = Window.partitionBy("claim_id", field_reason.isNull()).orderBy(
        *[F.col(name).desc_nulls_last() for name in tie_breakers]
    )

    return df.withColumn(
        "rejection_reason",
        F.coalesce(
            field_reason,
            F.when(F.row_number().over(window) > 1, F.lit("duplicate_claim_id")),
        ),
    )


# ── Fonctions publiques ───────────────────────────────────────────────────────


def clean_claims(df: DataFrame) -> DataFrame:
    """
    Applique les règles Silver sur un DataFrame Bronze :
    1. Écarte les enregistrements invalides
    2. Déduplique par claim_id (conserve le plus récent)
    3. Standardise les champs (casse, trim, cast des dates)

    Args:
        df : DataFrame Bronze brut

    Returns:
        DataFrame Silver nettoyé
    """
    kept = _classify(df).filter(F.col("rejection_reason").isNull()).drop("rejection_reason")
    return _standardize_fields(kept)


def build_quarantine(df: DataFrame, pipeline_run_id: str = "") -> DataFrame:
    """
    Construit la table de quarantaine à partir du DataFrame Bronze :
    - Enregistrements invalides (montant null/négatif/aberrant, claim_id null, date null)
    - Occurrences surnuméraires d'un claim_id (celle retenue par Silver est exclue)

    Complément exact de clean_claims : clean + quarantaine == bronze.

    Args:
        df              : DataFrame Bronze brut
        pipeline_run_id : ID du run Databricks ayant produit le rejet

    Returns:
        DataFrame de quarantaine avec rejection_reason, rejected_at et pipeline_run_id
    """
    return (
        _classify(df)
        .filter(F.col("rejection_reason").isNotNull())
        .withColumn("rejected_at", F.current_timestamp())
        .withColumn("pipeline_run_id", F.lit(pipeline_run_id))
    )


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
    pipeline_run_id: str = "",
) -> tuple[DataFrame, DataFrame]:
    """
    Point d'entrée du pipeline Silver – Claims.

    Args:
        spark   : SparkSession active
        catalog : Nom du catalogue Unity Catalog
        bronze_schema : Nom du schéma Bronze (source)
        silver_schema : Nom du schéma Silver (cible)
        pipeline_run_id : ID du run Databricks, tracé en quarantaine
    Returns:
        Tuple (df_clean, df_quarantine)
    """
    logger.info("Démarrage pipeline Silver – Claims (catalog=%s)", catalog)
    df_bronze = spark.table(f"{catalog}.{bronze_schema}.claims_raw")
    df_clean = clean_claims(df_bronze)
    df_quarantine = build_quarantine(df_bronze, pipeline_run_id)
    write_silver(spark, df_clean, df_quarantine, catalog, silver_schema)
    logger.info("Pipeline Silver terminé")
    return df_clean, df_quarantine
