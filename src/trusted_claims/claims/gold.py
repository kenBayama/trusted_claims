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

from collections.abc import Callable
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from trusted_claims.checks import validate_gold_quality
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

# Contrôles appliqués après écriture (format : checks.validate_gold_quality).
# open_claims_snapshot n'a pas de min_rows : aucun sinistre ouvert est un cas légitime.
GOLD_CHECKS: dict[str, list[dict]] = {
    "claims_provisions": [
        {"min_rows": 1},
        {"column": "claim_count", "not_null": True, "min_val": 0},
        {"column": "total_amount", "not_null": True, "min_val": 0},
        {"column": "gold_load_timestamp", "not_null": True},
    ],
    "claims_daily_summary": [
        {"min_rows": 1},
        {"column": "claim_count", "not_null": True, "min_val": 0},
        {"column": "total_amount", "not_null": True, "min_val": 0},
        {"column": "gold_load_timestamp", "not_null": True},
    ],
    "open_claims_snapshot": [
        {"column": "claim_id", "not_null": True},
        {"column": "claim_amount", "not_null": True, "min_val": 0},
        {"column": "snapshot_timestamp", "not_null": True},
    ],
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


def _write_table(
    spark: SparkSession,
    df: DataFrame,
    table_fqn: str,
    tags: dict[str, str],
) -> None:
    """Écrase la table Gold et applique les tags UC (idempotent)."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table_fqn)
    )
    apply_uc_tags(spark, table_fqn, tags)
    logger.info("Gold table écrite et taguée : %s", table_fqn)


def _run_table(
    spark: SparkSession,
    build: Callable[[DataFrame], DataFrame],
    source_fqn: str,
    table_fqn: str,
    tags: dict[str, str],
) -> int:
    """Lit Silver, construit l'agrégat, l'écrit et retourne le nombre de lignes écrites."""
    _write_table(spark, build(spark.table(source_fqn)), table_fqn, tags)
    return spark.table(table_fqn).count()


def run_provisions(spark: SparkSession, catalog: str, silver_schema: str, gold_schema: str) -> int:
    """
    Construit la table claims_provisions depuis claims_cleaned.

    Args:
        spark         : SparkSession active
        catalog       : Nom du catalogue Unity Catalog
        silver_schema : Nom du schéma Silver (source)
        gold_schema   : Nom du schéma Gold (cible)

    Returns:
        Nombre de lignes écrites
    """
    return _run_table(
        spark,
        build_provisions,
        f"{catalog}.{silver_schema}.claims_cleaned",
        f"{catalog}.{gold_schema}.claims_provisions",
        _UC_TAGS_PROVISIONS,
    )


def run_daily_summary(
    spark: SparkSession, catalog: str, silver_schema: str, gold_schema: str
) -> int:
    """
    Construit la table claims_daily_summary depuis claims_cleaned.

    Args et retour : voir run_provisions.
    """
    return _run_table(
        spark,
        build_daily_summary,
        f"{catalog}.{silver_schema}.claims_cleaned",
        f"{catalog}.{gold_schema}.claims_daily_summary",
        _UC_TAGS_DAILY,
    )


def run_open_snapshot(
    spark: SparkSession, catalog: str, silver_schema: str, gold_schema: str
) -> int:
    """
    Construit la table open_claims_snapshot depuis claims_cleaned.

    Args et retour : voir run_provisions.
    """
    return _run_table(
        spark,
        build_open_claims_snapshot,
        f"{catalog}.{silver_schema}.claims_cleaned",
        f"{catalog}.{gold_schema}.open_claims_snapshot",
        _UC_TAGS_SNAPSHOT,
    )


def validate_gold_output(catalog: str, gold_schema: str, pipeline_run_id: str) -> None:
    """
    Applique GOLD_CHECKS aux trois tables Gold claims.

    Args:
        catalog         : Nom du catalogue Unity Catalog
        gold_schema     : Nom du schéma Gold
        pipeline_run_id : ID du run Databricks

    Raises:
        ValueError : au premier contrôle de table en échec
    """
    for table_name, checks in GOLD_CHECKS.items():
        validate_gold_quality(
            domain="claims",
            catalog=catalog,
            table=f"{catalog}.{gold_schema}.{table_name}",
            checks=checks,
            pipeline_run_id=pipeline_run_id,
        )
