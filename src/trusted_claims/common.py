"""
Utilitaires communs – Trusted Claims
Helpers partagés entre toutes les couches : tags Unity Catalog, logging.

Ces fonctions sont utilisées par bronze, silver et gold pour garantir
une gouvernance uniforme (standards.md §6).
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def apply_uc_tags(
    spark: SparkSession,
    full_table_name: str,
    tags: dict[str, str],
) -> None:
    """
    Applique des tags Unity Catalog sur une table Delta (idempotent).
    SET TAGS écrase les tags du même nom s'ils existent déjà.

    Tags obligatoires (standards.md §6) : owner, domain, layer, sensitivity, sla.

    Args:
        spark           : SparkSession active
        full_table_name : Nom complet de la table (catalog.schema.table)
        tags            : Dictionnaire {clé: valeur} des tags UC à appliquer

    Example:
        >>> apply_uc_tags(spark, "trusted_claims.claims_bronze.claims_raw", {
        ...     "owner": "data-engineering",
        ...     "domain": "claims",
        ...     "layer": "bronze",
        ...     "sensitivity": "internal",
        ...     "sla": "none",
        ... })
    """
    tags_expr = ", ".join(f"'{k}' = '{v}'" for k, v in tags.items())
    spark.sql(f"ALTER TABLE {full_table_name} SET TAGS ({tags_expr})")
    logger.debug("Tags UC appliqués sur %s : %s", full_table_name, tags)
