"""
Gold layer – Claims domain
Agrégats métier pour le provisionnement et le reporting.

Source          : silver_claims.claims_cleaned
Transformations : agrégations par type/statut, synthèse quotidienne, snapshot sinistres ouverts
Qualité         : tables prêtes à la consommation (Finance, Risque, Conformité)
Expectations    : claim_count > 0 | total_amount > 0 | gold_load_timestamp NOT NULL
Tags UC         : owner=data-engineering, domain=claims, layer=gold, sensitivity=confidential
SLA             : T+1 (données disponibles le lendemain de l'incident)
Owner           : data-engineering
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from trusted_claims.common import apply_uc_tags

logger = logging.getLogger(__name__)

# Tags Unity Catalog (standards.md §6)
_UC_TAGS_PROVISIONS = {
    "owner": "data-engineering",
    "domain": "claims",
    "layer": "gold",
    "sensitivity": "confidential",
    "sla": "T+1",
}
_UC_TAGS_DAILY = {
    "owner": "data-engineering",
    "domain": "claims",
    "layer": "gold",
    "sensitivity": "confidential",
    "sla": "T+1",
}
_UC_TAGS_SNAPSHOT = {
    "owner": "data-engineering",
    "domain": "claims",
    "layer": "gold",
    "sensitivity": "confidential",
    "sla": "T+1",
}


def build_provisions(df: DataFrame) -> DataFrame:
    """
    Table de provisionnement : montants agrégés par type et statut de sinistre.

    Args:
        df : DataFrame Silver nettoyé

    Returns:
        DataFrame Gold claims_provisions
    """
    return (
        df.groupBy("claim_type", "claim_status")
        .agg(
            F.count("*").alias("claim_count"),
            F.sum("claim_amount").alias("total_amount"),
            F.avg("claim_amount").alias("avg_amount"),
            F.min("incident_date").alias("first_incident"),
            F.max("incident_date").alias("last_incident"),
        )
        .withColumn("gold_load_timestamp", F.current_timestamp())
    )


def build_daily_summary(df: DataFrame) -> DataFrame:
    """
    Synthèse quotidienne des sinistres par date d'incident et type.

    Args:
        df : DataFrame Silver nettoyé

    Returns:
        DataFrame Gold claims_daily_summary
    """
    return (
        df.groupBy("incident_date", "claim_type")
        .agg(
            F.count("*").alias("claim_count"),
            F.sum("claim_amount").alias("total_amount"),
        )
        .withColumn("gold_load_timestamp", F.current_timestamp())
    )


def build_open_claims_snapshot(df: DataFrame) -> DataFrame:
    """
    Photo instantanée des sinistres ouverts (utile pour le provisionnement).

    Args:
        df : DataFrame Silver nettoyé

    Returns:
        DataFrame Gold open_claims_snapshot
    """
    return (
        df.filter(F.col("claim_status") == "open")
        .select(
            "claim_id",
            "policy_id",
            "claim_type",
            "claim_amount",
            "incident_date",
            "report_date",
        )
        .withColumn(
            "days_since_incident",
            F.datediff(F.current_date(), F.col("incident_date")),
        )
        .withColumn("snapshot_timestamp", F.current_timestamp())
    )


def write_gold(
    spark: SparkSession,
    df_provisions: DataFrame,
    df_daily: DataFrame,
    df_snapshot: DataFrame,
    *,
    catalog: str = "trusted_claims",
    gold_schema: str = "claims_gold",
) -> None:
    """
    Écrit les DataFrames Gold dans Unity Catalog et applique les tags UC (idempotent).

    Args:
        spark         : SparkSession active
        df_provisions : DataFrame des provisions      → gold_claims.claims_provisions
        df_daily      : DataFrame synthèse quotidienne → gold_claims.claims_daily_summary
        df_snapshot   : DataFrame sinistres ouverts   → gold_claims.open_claims_snapshot
        catalog       : Nom du catalogue Unity Catalog
        gold_schema   : Nom du schéma Gold
    """
    table_configs = [
        (df_provisions, "claims_provisions", _UC_TAGS_PROVISIONS),
        (df_daily, "claims_daily_summary", _UC_TAGS_DAILY),
        (df_snapshot, "open_claims_snapshot", _UC_TAGS_SNAPSHOT),
    ]
    for df_out, table_name, tags in table_configs:
        table_fqn = f"{catalog}.{gold_schema}.{table_name}"
        (
            df_out.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(table_fqn)
        )
        apply_uc_tags(spark, table_fqn, tags)
        logger.info("Gold table écrite et taguée : %s", table_fqn)


def run(
    spark: SparkSession,
    catalog: str = "trusted_claims",
    silver_schema: str = "claims_silver",
    gold_schema: str = "claims_gold",
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """
    Point d'entrée du pipeline Gold – Claims.

    Args:
        spark   : SparkSession active
        catalog : Nom du catalogue Unity Catalog
        silver_schema : Nom du schéma Silver (source)
        gold_schema : Nom du schéma Gold (cible)

    Returns:
        Tuple (df_provisions, df_daily, df_snapshot)
    """
    logger.info("Démarrage pipeline Gold – Claims (catalog=%s)", catalog)
    df_silver = spark.table(f"{catalog}.{silver_schema}.claims_cleaned")
    df_provisions = build_provisions(df_silver)
    df_daily = build_daily_summary(df_silver)
    df_snapshot = build_open_claims_snapshot(df_silver)
    write_gold(
        spark,
        df_provisions,
        df_daily,
        df_snapshot,
        catalog=catalog,
        gold_schema=gold_schema,
    )
    logger.info("Pipeline Gold terminé")
    return df_provisions, df_daily, df_snapshot
