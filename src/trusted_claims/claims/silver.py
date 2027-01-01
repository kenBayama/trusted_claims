"""
Silver layer – Claims domain
Nettoyage, typage, déduplication et quarantaine des sinistres.

Source          : bronze_claims.claims_raw (lecture incrémentale, trigger availableNow)
Write mode      : MERGE sur claim_id (claims_cleaned), append (claims_quarantine)
Reprise         : la quarantaine est écrite avant le MERGE, avec txnAppId/txnVersion.
                  Reconstruire Silver = supprimer les deux tables ET le checkpoint.
Transformations : filtrage, standardisation (casse/trim/dates), déduplication par claim_id (keep latest)
Qualité         : rejet vers claims_quarantine avec rejection_reason explicite
Expectations    : claim_id NOT NULL | 0 < claim_amount < 100 000 | incident_date NOT NULL
Tags UC         : owner=data-engineering, domain=claims, layer=silver, sensitivity=internal
SLA             : none (couche intermédiaire)
Owner           : data-engineering
"""

from __future__ import annotations

from functools import partial
import logging

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from trusted_claims.common import apply_uc_tags

logger = logging.getLogger(__name__)

# Seuils de validation métier
AMOUNT_MIN: float = 0.0
AMOUNT_MAX: float = 100_000.0

_MERGE_KEY = "claim_id"
# Ordre de fraîcheur entre deux versions d'un même sinistre
_ORDER_COLUMNS = ["ingestion_timestamp", "source_file", "report_date"]
# Lot streaming ayant écrit la ligne Silver, pour reconnaître un lot rejoué
_BATCH_ID = "silver_batch_id"
# À changer si le checkpoint est recréé sans supprimer la quarantaine
_TXN_APP_ID = "trusted_claims.silver_quarantine"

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


def split_batch(
    batch: DataFrame,
    existing: DataFrame,
    batch_id: int,
    pipeline_run_id: str = "",
) -> tuple[DataFrame, DataFrame]:
    """
    Répartit un lot Bronze au regard de la table Silver existante.

    Args:
        batch           : nouvelles lignes Bronze
        existing        : table claims_cleaned avant application du lot
        batch_id        : numéro du micro-batch
        pipeline_run_id : ID du run Databricks, tracé en quarantaine

    Returns:
        Tuple (upserts, rejected) : lignes à MERGER dans Silver et lignes à
        ajouter à la quarantaine (rejets du lot et versions remplacées).
    """
    candidates = clean_claims(batch)
    # Les lignes écrites par ce même lot (rejeu) ne comptent pas comme existantes
    current = existing.filter(F.col(_BATCH_ID) != batch_id)
    current_order = current.select(_MERGE_KEY, F.struct(*_ORDER_COLUMNS).alias("_current_order"))
    compared = candidates.join(current_order, _MERGE_KEY, "left")
    wins = F.col("_current_order").isNull() | (F.struct(*_ORDER_COLUMNS) >= F.col("_current_order"))

    winners = compared.filter(wins)
    upserts = winners.select(*candidates.columns).withColumn(
        _BATCH_ID, F.lit(batch_id).cast("long")
    )
    stale = compared.filter(~wins).select(*batch.columns)
    replaced_ids = winners.filter(F.col("_current_order").isNotNull()).select(_MERGE_KEY)
    displaced = current.join(replaced_ids, _MERGE_KEY, "left_semi").select(*batch.columns)

    # Les dates typées de Silver reviennent au format texte de Bronze
    superseded = (
        stale.unionByName(displaced)
        .withColumn("incident_date", F.col("incident_date").cast("string"))
        .withColumn("report_date", F.col("report_date").cast("string"))
        .withColumn("rejection_reason", F.lit("duplicate_claim_id"))
        .withColumn("rejected_at", F.current_timestamp())
        .withColumn("pipeline_run_id", F.lit(pipeline_run_id))
    )
    rejected = build_quarantine(batch, pipeline_run_id).unionByName(superseded)
    return upserts, rejected


def _process_batch(
    batch: DataFrame,
    batch_id: int,
    *,
    cleaned_fqn: str,
    quarantine_fqn: str,
    pipeline_run_id: str,
) -> None:
    """Applique un micro-batch : ajout en quarantaine, puis MERGE dans Silver."""
    spark = batch.sparkSession
    upserts, rejected = split_batch(batch, spark.table(cleaned_fqn), batch_id, pipeline_run_id)

    # Avant le MERGE : les versions remplacées sont lues dans Silver
    (
        rejected.write.format("delta")
        .mode("append")
        .option("txnAppId", _TXN_APP_ID)
        .option("txnVersion", batch_id)
        .saveAsTable(quarantine_fqn)
    )
    (
        DeltaTable.forName(spark, cleaned_fqn)
        .alias("t")
        .merge(upserts.alias("s"), f"t.{_MERGE_KEY} = s.{_MERGE_KEY}")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def _create_tables(
    spark: SparkSession, bronze_fqn: str, cleaned_fqn: str, quarantine_fqn: str
) -> None:
    """Crée les tables Silver vides au premier run (sans effet si elles existent)."""
    empty = spark.table(bronze_fqn).limit(0)
    cleaned = clean_claims(empty).withColumn(_BATCH_ID, F.lit(0).cast("long"))
    cleaned.write.format("delta").mode("ignore").saveAsTable(cleaned_fqn)
    build_quarantine(empty).write.format("delta").mode("ignore").saveAsTable(quarantine_fqn)


def run(
    spark: SparkSession,
    catalog: str,
    bronze_schema: str,
    silver_schema: str,
    checkpoint_path: str,
    *,
    pipeline_run_id: str = "",
) -> None:
    """
    Point d'entrée du pipeline Silver – Claims.

    Args:
        spark           : SparkSession active
        catalog         : Nom du catalogue Unity Catalog
        bronze_schema   : Nom du schéma Bronze (source)
        silver_schema   : Nom du schéma Silver (cible)
        checkpoint_path : chemin du Volume des checkpoints
        pipeline_run_id : ID du run Databricks, tracé en quarantaine
    """
    bronze_fqn = f"{catalog}.{bronze_schema}.claims_raw"
    cleaned_fqn = f"{catalog}.{silver_schema}.claims_cleaned"
    quarantine_fqn = f"{catalog}.{silver_schema}.claims_quarantine"

    logger.info("Démarrage pipeline Silver – Claims (catalog=%s)", catalog)
    _create_tables(spark, bronze_fqn, cleaned_fqn, quarantine_fqn)
    query = (
        spark.readStream.table(bronze_fqn)
        .writeStream.foreachBatch(
            partial(
                _process_batch,
                cleaned_fqn=cleaned_fqn,
                quarantine_fqn=quarantine_fqn,
                pipeline_run_id=pipeline_run_id,
            )
        )
        .option("checkpointLocation", f"{checkpoint_path}/silver_claims")
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()

    apply_uc_tags(spark, cleaned_fqn, _UC_TAGS_CLEANED)
    apply_uc_tags(spark, quarantine_fqn, _UC_TAGS_QUARANTINE)
    logger.info("Pipeline Silver terminé")
