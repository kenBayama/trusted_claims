"""
Pre / Gate / Post task functions -- Trusted Claims
Fonctions appelees depuis les notebooks de pipeline (jamais de logique metier ici).

Standards : standards.md S2 (DAG pre/gate/post) et S5 (signatures checks.py)
"""

from __future__ import annotations

from datetime import UTC, datetime
import json
import logging
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def _active_spark() -> SparkSession:
    """Retourne la SparkSession active ou leve une erreur explicite."""
    spark = SparkSession.getActiveSession()
    if spark is None:
        raise RuntimeError("Aucune SparkSession active")
    return spark


def _log(level: str, event: str, pipeline_run_id: str, **kwargs: Any) -> None:
    """Emetteur de log JSON structure (standards.md S5)."""
    record = {
        "timestamp": datetime.now(UTC).isoformat(),
        "level": level,
        "event": event,
        "pipeline_run_id": pipeline_run_id,
        **kwargs,
    }
    getattr(logger, level.lower())(json.dumps(record))


# ---------------------------------------------------------------------------
# Pre tasks
# ---------------------------------------------------------------------------


def check_source(domain: str, volume_path: str, pipeline_run_id: str) -> None:
    """
    Pre task -- verifie que le Volume landing est accessible et contient des fichiers.

    Args:
        domain          : nom du domaine (ex: 'claims')
        volume_path     : chemin du Volume landing
        pipeline_run_id : ID du run Databricks

    Raises:
        RuntimeError : si le Volume est inaccessible ou sans fichier JSON non vide
    """
    landing = Path(volume_path)
    _log("INFO", "check_source.start", pipeline_run_id, domain=domain, path=volume_path)

    if not landing.is_dir():
        _log("ERROR", "check_source.failed", pipeline_run_id, domain=domain, path=volume_path)
        raise RuntimeError(f"Source inaccessible : {volume_path}")

    n_files = sum(1 for f in landing.glob("*.json") if f.stat().st_size > 0)
    if n_files == 0:
        _log("ERROR", "check_source.empty", pipeline_run_id, domain=domain, path=volume_path)
        raise RuntimeError(f"Source vide : {volume_path}")

    _log("INFO", "check_source.ok", pipeline_run_id, domain=domain, file_count=n_files)


def validate_infra(
    domain: str,
    catalog: str,
    env: str,
    pipeline_run_id: str,
    schemas: list[str] | None = None,
) -> None:
    """
    Pre task -- verifie que les schemas UC existent et sont accessibles.

    Args:
        domain          : nom du domaine (ex: 'claims')
        catalog         : catalogue Unity Catalog
        env             : environnement ('dev' | 'staging' | 'prod')
        pipeline_run_id : ID du run Databricks
        schemas         : schemas a verifier (defaut : {domain}_bronze/_silver/_gold)

    Raises:
        RuntimeError : si un schema est manquant
    """
    spark = _active_spark()
    schemas = schemas or [f"{domain}_bronze", f"{domain}_silver", f"{domain}_gold"]
    _log("INFO", "validate_infra.start", pipeline_run_id, domain=domain, env=env, schemas=schemas)

    missing = []
    for schema in schemas:
        try:
            spark.sql(f"USE {catalog}.{schema}")
        except Exception:
            missing.append(schema)

    if missing:
        _log("ERROR", "validate_infra.missing_schemas", pipeline_run_id, missing=missing)
        raise RuntimeError(f"Schemas UC manquants : {missing}")

    _log("INFO", "validate_infra.ok", pipeline_run_id, domain=domain, schemas=schemas)


# ---------------------------------------------------------------------------
# Gate task -- Classical Bronze -> Silver uniquement
# ---------------------------------------------------------------------------


def validate_counts(
    *,
    domain: str,
    catalog: str,
    bronze_table: str,
    silver_table: str,
    quarantine_table: str,
    pipeline_run_id: str,
    tolerance: float = 0.0,
) -> None:
    """
    Gate task -- verifie l'equation : bronze_count == silver_count + quarantine_count.
    Leve ValueError si l'equation n'est pas respectee (annule les tasks Gold dependantes).

    Args:
        domain           : nom du domaine
        catalog          : catalogue Unity Catalog
        bronze_table     : FQN table Bronze (catalog.schema.table)
        silver_table     : FQN table Silver nettoyee
        quarantine_table : FQN table quarantine
        pipeline_run_id  : ID du run Databricks
        tolerance        : fraction de tolerance acceptable (defaut 0.0 = strict)

    Raises:
        ValueError : si bronze != silver + quarantine (hors tolerance)
    """
    spark = _active_spark()
    _log("INFO", "validate_counts.start", pipeline_run_id, domain=domain)

    n_bronze = spark.table(bronze_table).count()
    n_silver = spark.table(silver_table).count()
    n_quarantine = spark.table(quarantine_table).count()
    n_expected = n_silver + n_quarantine
    delta = abs(n_bronze - n_expected)
    allowed = int(n_bronze * tolerance)

    _log(
        "INFO",
        "validate_counts.counts",
        pipeline_run_id,
        domain=domain,
        bronze=n_bronze,
        silver=n_silver,
        quarantine=n_quarantine,
        delta=delta,
        tolerance=tolerance,
    )

    if delta > allowed:
        msg = (
            f"Equation de parite non respectee : "
            f"bronze={n_bronze} != silver={n_silver} + quarantine={n_quarantine} "
            f"(delta={delta}, tolerance={allowed})"
        )
        _log("ERROR", "validate_counts.failed", pipeline_run_id, domain=domain, message=msg)
        raise ValueError(msg)

    _log("INFO", "validate_counts.ok", pipeline_run_id, domain=domain)


# ---------------------------------------------------------------------------
# Post task -- Gold (Classical)
# ---------------------------------------------------------------------------


def validate_gold_quality(
    domain: str,
    catalog: str,
    table: str,
    checks: list[dict],
    pipeline_run_id: str,
) -> None:
    """
    Post task -- controles statistiques Silver -> Gold.
    Pas de count parity : verifie completude, bornes et non-null.

    checks format : list of dicts avec cles optionnelles :
        column    : str   -- colonne a verifier
        not_null  : bool  -- exige non-null
        min_val   : float -- valeur minimale acceptable
        max_val   : float -- valeur maximale acceptable
        min_rows  : int   -- nombre minimal de lignes dans la table

    Args:
        domain          : nom du domaine
        catalog         : catalogue Unity Catalog
        table           : FQN table Gold
        checks          : liste de controles a appliquer
        pipeline_run_id : ID du run Databricks

    Raises:
        ValueError : si un controle echoue
    """
    spark = _active_spark()
    _log("INFO", "validate_gold_quality.start", pipeline_run_id, domain=domain, table=table)
    df = spark.table(table)
    n_rows = df.count()

    failures = []
    for chk in checks:
        col = chk.get("column")

        if "min_rows" in chk and n_rows < chk["min_rows"]:
            failures.append(f"min_rows: {n_rows} < {chk['min_rows']}")

        if col is None:
            continue

        col_data = df.select(col)

        if chk.get("not_null") and col_data.filter(f"{col} IS NULL").count() > 0:
            failures.append(f"{col}: null values found")

        if "min_val" in chk:
            actual = col_data.agg({col: "min"}).collect()[0][0]
            if actual is not None and actual < chk["min_val"]:
                failures.append(f"{col}: min={actual} < {chk['min_val']}")

        if "max_val" in chk:
            actual = col_data.agg({col: "max"}).collect()[0][0]
            if actual is not None and actual > chk["max_val"]:
                failures.append(f"{col}: max={actual} > {chk['max_val']}")

    if failures:
        _log("ERROR", "validate_gold_quality.failed", pipeline_run_id, failures=failures)
        raise ValueError(f"Controles Gold echoues sur {table} : {failures}")

    _log(
        "INFO",
        "validate_gold_quality.ok",
        pipeline_run_id,
        domain=domain,
        table=table,
        row_count=n_rows,
    )


# ---------------------------------------------------------------------------
# Post task -- DLT (Phase 4+)
# ---------------------------------------------------------------------------


def validate_dlt_output(
    pipeline_id: str,
    catalog: str,
    schema: str,
    pipeline_run_id: str,
) -> None:
    """
    Post task Phase 4+ -- lit les metriques depuis l'event log DLT.
    Acces via : {catalog}.{schema}.{pipeline_name}_event_log
    NE PAS utiliser system.lakeflow (metriques Workflows, pas DLT).

    Args:
        pipeline_id     : ID du pipeline DLT Databricks
        catalog         : catalogue Unity Catalog
        schema          : schema contenant l'event log
        pipeline_run_id : ID du run Databricks

    Raises:
        RuntimeError : si des evenements ERROR sont detectes dans l'event log
    """
    spark = _active_spark()
    _log("INFO", "validate_dlt_output.start", pipeline_run_id, pipeline_id=pipeline_id)

    event_log_table = f"{catalog}.{schema}.{pipeline_id}_event_log"
    try:
        errors = spark.table(event_log_table).filter("level = 'ERROR'").count()
    except Exception as exc:
        _log("WARNING", "validate_dlt_output.no_event_log", pipeline_run_id, error=str(exc))
        return

    if errors > 0:
        _log("ERROR", "validate_dlt_output.errors_found", pipeline_run_id, error_count=errors)
        raise RuntimeError(f"Pipeline DLT {pipeline_id} : {errors} erreurs dans l'event log")

    _log("INFO", "validate_dlt_output.ok", pipeline_run_id, pipeline_id=pipeline_id)


# ---------------------------------------------------------------------------
# Post task -- Notification SLA (run_if: ALL_DONE obligatoire cote Workflow)
# ---------------------------------------------------------------------------


def notify_sla(
    domain: str,
    status: str,
    details: dict,
    pipeline_run_id: str,
) -> None:
    """
    Post task -- toujours execute grace a run_if: ALL_DONE dans le Workflow.
    Phase 2  : logging structure JSON uniquement.
    Phase 10 : notification reelle (Teams, email, PagerDuty) avec contexte enrichi.

    Args:
        domain          : nom du domaine
        status          : statut du pipeline ('SUCCESS' | 'FAILED' | 'PARTIAL')
        details         : informations complementaires (counts, erreurs, duree...)
        pipeline_run_id : ID du run Databricks
    """
    _log(
        "INFO" if status == "SUCCESS" else "WARNING",
        "notify_sla",
        pipeline_run_id,
        domain=domain,
        status=status,
        details=details,
    )
    # Phase 10 : remplacer par appel Teams/email/PagerDuty


def report_pipeline_status(
    domain: str,
    task_states: dict[str, str],
    details: dict,
    pipeline_run_id: str,
) -> None:
    """
    Post task -- journalise le statut reel du pipeline, puis echoue si une task a echoue.

    post_notify_sla est la derniere task du DAG : si elle reussit, Databricks classe le
    run en "Succeeded with failures" et n'envoie pas l'email on_failure.

    Args:
        domain          : nom du domaine
        task_states     : result_state de chaque task, par task_key
        details         : informations complementaires
        pipeline_run_id : ID du run Databricks

    Raises:
        RuntimeError : si un etat differe de 'success' ou si aucun etat n'est fourni
    """
    failed = {task: state for task, state in task_states.items() if state != "success"}
    status = "FAILED" if failed or not task_states else "SUCCESS"
    notify_sla(domain, status, {**details, "failed_tasks": failed}, pipeline_run_id)

    if status == "FAILED":
        raise RuntimeError(f"Pipeline {domain} en echec : {failed or 'aucun etat recu'}")
