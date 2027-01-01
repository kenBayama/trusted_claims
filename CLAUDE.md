# CLAUDE.md – Trusted Claims

POC Databricks Observabilité & Data Quality (Banque-Assurance).  
Production Ready (sauf volumes et compute limités – Free Edition, objectif < 30 €).

## Commandes
- Format : `ruff format src/ tests/`
- Lint : `ruff check src/ tests/`
- Types : `mypy src/`
- Tests unitaires : `pytest tests/unit/ -v`
- Bundle : `databricks bundle validate -t prod` (toujours préciser la target)

## Règles absolues
- Toujours créer une branche `feat/...` avant toute modification. Jamais de commit direct sur `main`.
- Logique métier uniquement dans `src/`. Notebooks = orchestration fine uniquement. Jamais de `%run`.
- Imports uniquement via `from trusted_claims...`. Jamais de DataFrame passé en paramètre aux fonctions de `checks.py` (elles lisent depuis UC).
- Bronze = append (Auto Loader + checkpoint dans Volume UC). Silver = MERGE sur clé métier + quarantaine. Gold = overwrite.
- `post_notify_sla` doit toujours avoir `run_if: ALL_DONE`.
- VACUUM uniquement dans un job dédié, jamais dans le pipeline de données.
- Tags UC uniquement via `apply_uc_tags()` dans `common.py`. Secrets uniquement via `dbutils.secrets.get()`.
- Organisation code : domaine → couche (jamais l’inverse).

## Architecture & contraintes
- Catalogue UC : `trusted_claims`. Domaine principal : `claims` (schemas `claims_bronze/silver/gold`).
- Serverless prioritaire. Clusters classiques : auto-termination ≤ 10 min.
- Volumes limités (1k–5k lignes). Suivi des coûts via system tables.
- Type hints obligatoires. Logging JSON structuré. Tests obligatoires avant commit.

## Docs de référence (à lire si besoin)
- Standards techniques détaillés : `docs/standards.md`
- Definition of Done : `docs/definition-of-done.md`
- Règles de coût : `docs/cost-rules.md`
- Conventions Git : `docs/git-conventions.md`

## Gotchas
- Pour les métriques DLT : utiliser `event_log("pipeline_id")`, pas `system.lakeflow`.
- Checkpoint Bronze doit être dans un Volume UC persistant.