# Standards de developpement & architecture - Trusted Claims

## 1. Principes generaux

- **Production Ready** : le code, la structure, la documentation et les pratiques doivent etre de niveau production.
  Seules exceptions volontaires : volumes de donnees reduits et compute limite (contraintes Free Edition et cout).
- **Unity Catalog first** : toutes les tables, vues et volumes vivent dans Unity Catalog.
- **Infrastructure as Code** : Asset Bundles (databricks.yml) pour jobs, pipelines, permissions et monitoring.
- **Idempotence** : tous les pipelines et notebooks doivent pouvoir etre reexecutes sans effet de bord indesirable.
- **Observabilite native** : lineage, tags, ownership, system tables et Lakehouse Monitoring des la conception.
- **Secret management** : zero credential hardcode. Tous les secrets passent par Databricks Secret Scopes
- **Authentification CLI / Asset Bundles** : OAuth U2M obligatoire pour le développement local
  et les opérations attended (voir ADR 0002). Les Personal Access Tokens (PAT) sont interdits
  pour les nouveaux usages. Les Service Principals ne sont pas utilisés en Free Edition
  (limitation Account Console).
  (`dbutils.secrets.get()`). Aucun mot de passe, token ou cle dans le code, les notebooks ou les bundles.
- **Authentification CLI / Asset Bundles** : OAuth U2M obligatoire pour le développement local
  et les opérations attended (voir ADR 0002). Les Personal Access Tokens (PAT) sont interdits
  pour les nouveaux usages. Les Service Principals ne sont pas utilisés en Free Edition
  (limitation Account Console).
- **Qualite du code** : type hints obligatoires, formatage automatique et linting (Ruff), type checking
  (mypy). Configuration centralisee dans `pyproject.toml`.
- **Tests** : logique metier dans `src/` couverte par des tests unitaires dans `tests/`. Les notebooks ne sont
  pas testables directement - la logique metier doit etre extraite dans des modules Python.
- **Alerting a deux couches** :
  - Couche 1 (natif Databricks) : `email_notifications` dans le bundle - declenche pour toute task en echec,
    y compris Bronze et Silver. Zero code, latence en secondes.
  - Couche 2 (code-level) : `post_notify_sla` avec `run_if: ALL_DONE` - s'execute toujours quelle que soit
    la task en echec. Phase 2 : logging structure JSON. Phase 10 : notification reelle.

---

## 2. Conventions de nommage

### Tableau de reference

| Element | Convention | Exemple | Phase |
|---------|------------|---------|-------|
| Catalogue | snake_case, court | `data_quality` | Toutes |
| Schema | `{domain}_{layer}` | `claims_bronze`, `claims_gold` | Toutes |
| Table | snake_case, descriptif | `claims_raw`, `claims_cleaned`, `claims_provisions` | Toutes |
| Colonne | snake_case | `claim_id`, `claim_amount`, `incident_date` | Toutes |
| Workflow complet + pre/gate/post (Classical) | `${var.env}_{domain}_pipeline` | `prod_claims_pipeline` | 2-3 |
| Job couche independante | `${var.env}_{domain}_{layer}` | `prod_claims_bronze` | 2-3 |
| Job Gold dedie (SLA/owner distinct) | `${var.env}_{domain}_{purpose}` | `prod_claims_provisions` | 2-3 |
| DLT Pipeline (donnees + expectations) | `${var.env}_{domain}_dlt` | `prod_claims_dlt` | 4+ |
| DLT Pipeline dedie (SLA distinct) | `${var.env}_{domain}_{purpose}_dlt` | `prod_claims_provisions_dlt` | 4+ |
| Workflow orchestrateur DLT + pre/post | `${var.env}_{domain}_orchestration` | `prod_claims_orchestration` | 4+ |
| Volume | snake_case | `landing_zone` | Toutes |

> `${var.env}` est une variable Databricks Asset Bundle injectee par la target au deploiement.
> Elle n'est jamais ecrite en dur dans le nom du job. Valeurs : `dev`, `staging`, `prod`.

---

### Regle de decision - Classical Workflow (Phase 2-3)

La regle se base sur trois criteres evalues pour l'ensemble des tables a produire dans un domaine :

| Critere | Identique pour toutes les tables | Different pour certaines tables |
|---------|----------------------------------|----------------------------------|
| Schedule | -> Meme Workflow (tasks) | -> Jobs separes |
| SLA | -> Meme Workflow (tasks) | -> Jobs separes |
| Owner / equipe | -> Meme Workflow (tasks) | -> Jobs separes |

**Regle principale** : schedule + SLA + owner identiques -> un seul Workflow `${var.env}_{domain}_pipeline`.
**Exception** : un critere diverge -> jobs separes `${var.env}_{domain}_{purpose}` ou `${var.env}_{domain}_{layer}`.
**Recursivite** : au sein d'un job dedie, les tables avec meme SLA + owner = tasks paralleles.

Exemple Phase 2 (cas standard - tout aligne) :

```
prod_claims_pipeline
  task: pre_check_source      (max_retries: 2)
  task: pre_validate_infra    (max_retries: 0)
  task: bronze_ingest         (depends: pre tasks        | max_retries: 2)
  task: silver_transform      (depends: bronze_ingest    | max_retries: 1)
  task: validate_silver       (depends: silver_transform | max_retries: 0)  <- GATE
  task: gold_provisions       (depends: validate_silver  | parallele | max_retries: 1)
  task: gold_daily_summary    (depends: validate_silver  | parallele | max_retries: 1)
  task: gold_open_snapshot    (depends: validate_silver  | parallele | max_retries: 1)
  task: validate_gold_output  (depends: all gold tasks   | max_retries: 0)
  task: post_notify_sla       (depends: validate_gold_output | run_if: ALL_DONE | max_retries: 1)
                               S'execute TOUJOURS - echec Bronze, Silver ou Gold inclus
```

> `run_if: ALL_DONE` sur `post_notify_sla` est obligatoire. Sans cette configuration, tout echec
> Bronze ou Silver rend le pipeline silencieux - aucune notification n'est envoyee.

Exemple phases futures (SLA distincts) :

```
prod_claims_pipeline          Bronze + Silver + gate Silver, nightly
  task: pre_check_source      (max_retries: 2)
  task: pre_validate_infra    (max_retries: 0)
  task: bronze_ingest         (max_retries: 2)
  task: silver_transform      (max_retries: 1)
  task: validate_silver       (max_retries: 0)   <- GATE
  task: validate_gold_output  (max_retries: 0)
  task: post_notify_sla       (run_if: ALL_DONE | max_retries: 1)

prod_claims_provisions        Gold Finance, SLA T+0, toutes les 2h
  task: pre_check_source      (max_retries: 2)
  task: build_provisions      (max_retries: 1)
  task: validate_gold_output  (max_retries: 0)
  task: post_notify_sla       (run_if: ALL_DONE | max_retries: 1)

prod_claims_reporting         Gold Risk + Compliance, SLA T+1, nightly
  task: pre_check_source      (max_retries: 2)
  task: gold_daily_summary    (parallele | max_retries: 1)
  task: gold_open_snapshot    (parallele | max_retries: 1)
  task: validate_gold_output  (max_retries: 0)
  task: post_notify_sla       (run_if: ALL_DONE | max_retries: 1)
```

---

### Regle de decision - DLT Pipeline (Phase 4+)

Les Expectations DLT remplacent les gate tasks Classical.

| Expectation DLT | Comportement | Equivalent Classical |
|-----------------|--------------|----------------------|
| `@dlt.expect` | Log la violation, continue | Warning silencieux |
| `@dlt.expect_or_drop` | Rejette la ligne, quarantine native, continue | Quarantine Silver |
| `@dlt.expect_or_fail` | Echec pipeline entier - tables aval non mises a jour | Gate task |

**Dans le DLT Pipeline `${var.env}_{domain}_dlt` :**
- Toutes les transformations Bronze -> Silver -> Gold (DAG infere depuis les dependances entre tables)
- Ingestion Bronze via `spark.readStream.format("cloudFiles")` dans la table DLT Bronze
- Lecture inter-tables DLT via `dlt.read_stream("table_name")` (tables DLT uniquement)
- Quarantine Silver via `@dlt.expect_or_drop`
- Gate Silver via `@dlt.expect_or_fail` sur une table de completude
- Qualite Gold via `@dlt.expect_or_fail` sur les tables Gold

> `spark.readStream.format("cloudFiles")` = sources externes (landing zone).
> `dlt.read_stream()` = lecture d'une autre table DLT. Les deux ont des roles distincts.

**Dans le Workflow `${var.env}_{domain}_orchestration` :**
- `pre_check_source`, `pre_validate_infra` (inchanges)
- Task de declenchement du pipeline DLT
- `post_validate_output` : lecture metriques DLT via `event_log("pipeline_id")`
  ou `{catalog}.{schema}.{pipeline_name}_event_log`
  (`system.lakeflow` contient les metriques des Databricks Workflows, pas des pipelines DLT)
- `post_notify_sla` avec `run_if: ALL_DONE`

Exemple Phase 4+ (5 tasks vs 10 en Classical) :

```
prod_claims_orchestration
  task: pre_check_source      (max_retries: 2)
  task: pre_validate_infra    (max_retries: 0)
  task: claims_dlt            DLT Pipeline prod_claims_dlt
                              (gates et quarantine absorbes par les Expectations)
  task: post_validate_output  (depends: claims_dlt       | max_retries: 0)
  task: post_notify_sla       (depends: post_validate_output | run_if: ALL_DONE | max_retries: 1)
```

Quand creer deux DLT Pipelines distincts :
- SLA ou schedules differents entre groupes de tables
- Owners differents entre groupes de tables
- Flux sans dependance entre les deux groupes

---

### Pre / Gate / Post tasks - Standard obligatoire pour tout pipeline de production

**Pre tasks (avant toute transformation) :**

| Task | Role | max_retries | Phase |
|------|------|-------------|-------|
| `pre_check_source` | Verifie la disponibilite des donnees sources | 2 | 2 |
| `pre_validate_infra` | Verifie l'accessibilite des schemas UC et du catalogue | 0 | 2 |
| `pre_check_last_run` | Verifie que le dernier run s'est termine proprement | 0 | 7 |

**Gate tasks - Classical uniquement (entre couches) :**

| Task | Role | max_retries | Transition | Phase |
|------|------|-------------|------------|-------|
| `validate_silver` | `input = output + quarantine` - echec = Gold annule | 0 | Bronze -> Silver | 2-3 |

> En Phase 4+ (DLT) : remplace par `@dlt.expect_or_fail` dans la definition des tables.

**Post tasks (apres toutes les transformations) :**

| Task | Role | run_if | max_retries | Phase |
|------|------|--------|-------------|-------|
| `validate_gold_output` | Completude, bornes, non-null sur les agregats Gold | ALL_SUCCESS | 0 | 2 |
| `post_validate_output` | Lecture event log DLT via `event_log()` | ALL_SUCCESS | 0 | 4+ |
| `post_notify_sla` | Logging structure Phase 2, notification reelle Phase 10 | **ALL_DONE** | 1 | 2 |
| `post_trigger_downstream` | Declenche les jobs dependants | ALL_SUCCESS | 1 | 6 |
| `post_update_metrics` | Alimente les tables de monitoring custom | ALL_SUCCESS | 0 | 7 |

**Regles obligatoires :**
1. `post_notify_sla` a toujours `run_if: ALL_DONE` - sans ca, les echecs Bronze/Silver sont silencieux.
2. Les tasks de validation ont `max_retries: 0` - elles sont deterministes, un retry ne change rien.
3. `bronze_ingest` a `max_retries: 2` - les erreurs reseau et source sont souvent transientes.

**Niveaux d'alerting :**

| Niveau | Declencheur | Canal | Phase |
|--------|-------------|-------|-------|
| P1 Critique | Echec pipeline + SLA breach | PagerDuty | 10 |
| P2 Important | Echec pipeline (SLA pas encore breach) | Email natif Databricks (Couche 1) | 2 |
| P2 Enrichi | Meme echec avec contexte metier complet | Teams / email custom (Couche 2) | 10 |
| P3 Warning | Taux de rejet quarantine eleve | Email digest | 7 |

---

## 3. Architecture Medallion

**Format :** Delta obligatoire pour toutes les tables. Aucune table Parquet, CSV ou autre format
en production. Delta garantit les transactions ACID, le time travel et l'optimisation automatique.

**Write mode par couche :**

| Couche | Write mode | Pattern | Raison |
|--------|------------|---------|--------|
| Bronze | `append` | Auto Loader + trigger availableNow | Conservation historique brut, audit trail |
| Silver | `MERGE` | Upsert sur cle metier | Deduplication, idempotence, pas de doublons |
| Gold | `overwrite` | Recompute complet depuis Silver | Toujours coherent, idempotent nativement |

> Exception Bronze : `overwrite` acceptable pour tables de reference petites (lookups).
> Doit etre documente explicitement dans le module.

**Bronze - Standard d'ingestion :**

Databricks recommande Auto Loader (`cloudFiles`) pour toute ingestion de fichiers depuis une landing zone.
`spark.read` relit tous les fichiers a chaque execution - pas idempotent, ne passe pas a l'echelle.

```python
# Standard Bronze production
# Le checkpoint DOIT etre dans un Volume UC persistant - jamais dans /tmp
ckpt = f"/Volumes/{catalog}/trusted_claims/checkpoints/bronze_{table}"

df = (spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "json")
      .option("cloudFiles.schemaLocation", ckpt)
      .load(volume_path))

(df.writeStream
   .format("delta")
   .trigger(availableNow=True)
   .option("checkpointLocation", ckpt)
   .toTable(f"{catalog}.{domain}_bronze.{table}"))
```

Auto Loader garantit : exactement-une-fois par fichier, decouverte incrementale, scalabilite
a des millions de fichiers, gestion native de l'evolution de schema.

> Checkpoint dans UC Volume persistant obligatoire. Si le checkpoint est perdu, tous les fichiers
> Bronze sont retraites depuis le debut - duplication massive des donnees.

`spark.read` autorise uniquement pour :
- Tables de reference petites et stables (lookups)
- Recharges completes explicitement documentees (full reload)

**Silver :** Nettoyage, deduplication, typage fort, quarantine des rejets, Expectations.
MERGE sur cle metier pour l'idempotence. La cle de merge doit etre definie et documentee
explicitement dans `silver.py`. Table properties `autoOptimize` activees a la creation.

**Gold :** Agregats metier, Data Contracts, SLA defini. Overwrite complet depuis Silver.
Z-ORDER sur les colonnes les plus filtrees. OPTIMIZE apres chaque ecriture.

**Maintenance Delta :**

| Operation | Quand | Ou | Parametres |
|-----------|-------|----|------------|
| `autoOptimize.optimizeWrite` | A la creation de la table (Silver et Gold) | Pipeline code | TBLPROPERTIES |
| `autoOptimize.autoCompact` | A la creation de la table (Silver et Gold) | Pipeline code | TBLPROPERTIES |
| `OPTIMIZE ... ZORDER BY` | Apres chaque ecriture Gold | Pipeline Gold | Sur colonnes les plus filtrees |
| `VACUUM RETAIN 168 HOURS` | Hebdomadaire | Job maintenance dedie | Pas dans le pipeline de donnees |

> VACUUM dans un job de maintenance dedie (`${var.env}_maintenance_pipeline`),
> pas dans le pipeline de donnees. Il peut durer longtemps et n'est pas lie au SLA du pipeline.

**Evolution de schema :** `mergeSchema` non autorise sans validation explicite. Toute modification
de schema source est traitee comme un evenement : validation, test, ADR si impact majeur.

**Chaque couche doit documenter dans sa docstring de module :**
- Source(s) et format attendu
- Write mode et pattern d'ecriture
- Cle de merge (Silver uniquement)
- Transformations appliquees
- Expectations et contraintes de qualite
- Tags UC, owner et SLA (obligatoire sur Gold)

---

## 4. Qualite des donnees

### Principe : controle adapte a la nature de la transformation

**Bronze -> Silver (transformation, filtrage, deduplication) :**
- Equation d'equilibre obligatoire : `input_count = output_count + quarantine_count`
- Chaque ligne en entree est soit acceptee (Silver), soit rejetee avec motif (Quarantine)
- Classical : gate task `validate_silver` appelle `checks.validate_counts()` - echec = Gold annule
- DLT : `@dlt.expect_or_drop` (quarantine native) + `@dlt.expect_or_fail` (gate sur completude)
- Code : `validate_counts(domain, catalog, bronze_table, silver_table, quarantine_table)`

**Silver -> Gold (agregation metier) :**
- La reduction de lignes est intentionnelle - aucun count check de parite
- Controles : completude des cles metier, bornes statistiques, non-null sur colonnes critiques,
  seuil minimal de lignes
- Classical : post task `validate_gold_output` appelle `checks.validate_gold_quality()`
- DLT : `@dlt.expect_or_fail` directement sur les tables Gold
- Code : `validate_gold_quality(domain, catalog, table, checks)`

**Quarantine (Silver) :**
- Table dediee : `{domain}_silver.{table}_quarantine`
- Champs obligatoires :

| Champ | Type | Description |
|-------|------|-------------|
| `rejection_reason` | STRING | Motif de rejet lisible |
| `rejected_at` | TIMESTAMP | Horodatage du rejet |
| `pipeline_run_id` | STRING | ID du run Databricks ayant produit le rejet |
| `source_file` | STRING | Fichier source si applicable |

- Alerting P3 si taux de rejet depasse le seuil defini (Phase 7 - Lakehouse Monitoring)

---

## 5. Code

### Principes
- Logique metier reutilisable dans `src/` (modules Python). Les notebooks restent fins : ils orchestrent.
- PySpark / Spark SQL privilegie. Organisation : **domaine -> couche** (jamais couche -> domaine).
- Type hints obligatoires sur toutes les fonctions publiques.
- Chaque domaine est autonome et independant des autres.
- **`import` depuis `src/trusted_claims/` uniquement - jamais `%run`.**
  `%run` cree des dependances implicites entre notebooks, impossibles a tester et difficiles a tracer.

### Qualite du code

Outils configures dans `pyproject.toml` (PEP 517/621 - standard officiel Python, recommande par PyPA).
Pas de `setup.py`, `.flake8`, `pytest.ini` ou `mypy.ini` separes : tout dans `pyproject.toml`.

| Outil | Role | Commande |
|-------|------|----------|
| `ruff` | Formatage automatique | `ruff format src/ tests/` |
| `ruff` | Linting (remplace flake8 + isort) | `ruff check src/ tests/` |
| `mypy` | Type checking statique | `mypy src/` |
| `pytest` | Tests unitaires | `pytest tests/` |

### Installation du package sur cluster Databricks

`src/trusted_claims/` doit etre installe comme package Python sur le cluster pour que les imports
fonctionnent. Sans cette etape, `from trusted_claims.checks import ...` leve un `ImportError`.

| Contexte | Mecanisme | Commande |
|----------|-----------|----------|
| Developpement (Phase 2) | `%pip install` dans le notebook | `%pip install -e /Workspace/path/to/repo` |
| Production (Phase 3+) | Wheel file dans UC Volume + library bundle | `python -m build` -> upload -> bundle config |

Production (Phase 3+) :

```yaml
# resources/jobs/claims_pipeline.yml
libraries:
  - whl: /Volumes/${var.catalog}/shared/libs/trusted_claims-0.1.0-py3-none-any.whl
```

Le wheel est build en CI et uploade dans le Volume UC partage avant le deploiement.

### Logging structure

Format JSON obligatoire pour tous les modules `src/`. Champs minimum :

```json
{
  "timestamp":       "ISO8601",
  "level":           "INFO | WARNING | ERROR",
  "domain":          "claims",
  "layer":           "bronze | silver | gold",
  "pipeline_run_id": "run_123456",
  "job_id":          "789",
  "message":         "Description lisible de l'evenement",
  "metrics": {
    "input_rows":    1000,
    "output_rows":   950,
    "rejected_rows": 50
  }
}
```

`pipeline_run_id` present dans tous les logs et dans la table quarantine - correlation garantie.

### Structure cible

```
pyproject.toml               # Package Python + config Ruff, mypy, pytest (PEP 517/621)
src/
`-- trusted_claims/
    |-- __init__.py          # Package Python valide - requis pour imports sur cluster
    |-- common.py            # Utilitaires partages : apply_uc_tags(), logging structure JSON
    |-- checks.py            # Pre/gate/post tasks (voir signatures ci-dessous)
    |-- claims/
    |   |-- __init__.py
    |   |-- bronze.py        # Ingestion Auto Loader + append (checkpoint UC Volume)
    |   |-- silver.py        # MERGE sur cle metier + quarantaine
    |   `-- gold.py          # Overwrite + OPTIMIZE + Z-ORDER
    |-- policies/
    |   `-- __init__.py      # Domaine prevu - schema UC deja provisionne
    `-- customers/
        `-- __init__.py      # Domaine prevu - schema UC deja provisionne
notebooks/                   # Points d'entree fins - import depuis src/, jamais %run
resources/                   # Infrastructure as Code (Asset Bundles)
tests/
|-- unit/                    # Tests unitaires (logique metier de src/)
`-- integration/             # Tests integration (Phase 6+)
```

### Signatures checks.py

```python
# --- Pre tasks ---
def check_source(domain: str, catalog: str, volume_path: str) -> None:
    """Verifie la disponibilite des donnees sources dans la landing zone."""

def validate_infra(domain: str, catalog: str, env: str) -> None:
    """Verifie l'accessibilite des schemas UC et du catalogue."""

# --- Gate task - Classical Bronze/Silver uniquement ---
def validate_counts(
    domain: str, catalog: str,
    bronze_table: str, silver_table: str, quarantine_table: str
) -> None:
    """
    Verifie bronze_count = silver_count + quarantine_count.
    Leve ValueError si l'equation n'est pas respectee.
    En Databricks Workflow : l'exception annule automatiquement les tasks Gold dependantes.
    Utilise SparkSession.getActiveSession() - pas de df passe en parametre.
    """

# --- Post task - Gold (Classical) ---
def validate_gold_quality(
    domain: str, catalog: str, table: str,
    checks: list[dict]
) -> None:
    """
    Verifie completude et validite statistique d'une table agregee.
    checks : [{column, min_val, max_val, not_null, min_rows}]
    Lit la table depuis UC en interne - pas de df passe en parametre.
    """

# --- Post task - DLT (Phase 4+) ---
def validate_dlt_output(pipeline_id: str, catalog: str, schema: str) -> None:
    """
    Phase 4+ : lit les metriques DLT depuis l'event log du pipeline.
    Acces via : event_log("pipeline_id")
           ou : {catalog}.{schema}.{pipeline_name}_event_log
    NE PAS utiliser system.lakeflow - contient les metriques Workflows, pas DLT.
    """

# --- Post task - Notification (run_if: ALL_DONE obligatoire cote Workflow) ---
def notify_sla(domain: str, status: str, details: dict) -> None:
    """
    Toujours execute grace a run_if: ALL_DONE dans le Workflow.
    Phase 2  : logging structure JSON uniquement.
    Phase 10 : notification reelle (Teams, email, PagerDuty) avec contexte enrichi.
    """
```

Domaines actifs : `claims` (Phase 2 complete).
Domaines prevus : `policies`, `customers` (schemas UC deja provisionnes, `__init__.py` crees).

---

## 6. Gouvernance Unity Catalog

**Tags obligatoires sur chaque table** : `owner`, `domain`, `layer`, `sensitivity`, `sla`.
Appliques via `apply_uc_tags()` dans `common.py` - jamais manuellement.

**Comments obligatoires sur chaque table et colonne critique :**

```sql
-- Table
COMMENT ON TABLE claims_gold.claims_provisions
IS 'Provisions sinistres agreges par type et statut. SLA T+0. Owner: actuariat.';

-- Colonnes critiques
COMMENT ON COLUMN claims_gold.claims_provisions.total_provisions
IS 'Montant total provisionne en euros. Ne peut pas etre negatif.';
```

Tags = filtrage et gouvernance automatise. Comments = documentation dans le data catalog UC.
Les deux sont complementaires et obligatoires.

**Privileges** : least-privilege - READ sur Silver pour les consommateurs, READ/WRITE uniquement
pour les pipelines de production via service principal.

**Row-level security et column masking** pour les donnees sensibles (Phase 8).

---

## 7. Asset Bundles

### Structure des ressources

- Un seul `databricks.yml` a la racine du projet.
- Ressources separees par type :
  - `resources/schemas.yml`         : schemas Unity Catalog (tous les domaines, toutes les couches)
  - `resources/jobs/`               : definitions des Workflows avec alerting et retry (Phase 3+)
  - `resources/pipelines/`          : definitions des pipelines DLT (Phase 4+)
  - `resources/jobs/maintenance/`   : jobs de maintenance Delta (VACUUM, OPTIMIZE hebdomadaire)

### Variables et targets

- `${var.env}` : prefixe d'environnement injecte par la target (`dev`, `staging`, `prod`).
- `${var.catalog}` : catalogue Unity Catalog cible, varie par environnement.
- Target `dev` : `mode: development` - ajoute le prefix `[dev username]` aux noms de jobs et pipelines
  pour l'isolation par developpeur. Pas de collision entre environments.
- Target `prod` : toujours `mode: production` (garde-fous, prevention des suppressions accidentelles).
- Ne jamais hardcoder noms de jobs, catalogues, warehouses ou secrets dans le bundle.

### Alerting natif - configuration obligatoire par job

Chaque job defini dans `resources/jobs/` inclut obligatoirement :

```yaml
email_notifications:
  on_failure:
    - data-team@company.com
  on_success:
    - data-team@company.com
notification_settings:
  no_alert_for_skipped_runs: false
  no_alert_for_canceled_runs: false
```

Filet de securite primaire (Couche 1) : declenche pour tout echec Bronze, Silver ou Gold,
sans aucun code supplementaire, avec une latence de quelques secondes.

### Retry policy par type de task

| Type de task | max_retries | Justification |
|--------------|-------------|---------------|
| `pre_check_source` | 2 | Zone d'atterrissage parfois en retard (transient) |
| `pre_validate_infra` | 0 | Deterministe |
| `bronze_ingest` | 2 | Erreurs reseau et source souvent transientes |
| `silver_transform` | 1 | Erreur data rare, rarement transiente |
| `validate_silver` | 0 | Deterministe |
| `gold_*` | 1 | Idempotent, retry acceptable |
| `validate_gold_output` | 0 | Deterministe |
| `post_notify_sla` | 1 | La notification peut echouer pour raison reseau |

### Compute

- **Job clusters ephemeres** en production : crees au debut du job, detruits a la fin.
  Garantit l'isolation et optimise les couts. Pas de cluster all-purpose partage en production.
- **Databricks Runtime LTS** : toujours utiliser une version LTS en production pour la stabilite.
- Serverless a evaluer selon disponibilite et cout (ADR Phase 5).

### Workflow de deploiement

Le target doit toujours etre explicite pour eviter tout deploiement sur le mauvais environnement :

```bash
databricks bundle validate -t prod
databricks bundle deploy -t prod
databricks bundle run -t prod {job_name}
```

### Schemas Unity Catalog - principe infrastructure

- Les schemas UC sont de l'infrastructure, pas du code pipeline.
- Tous les schemas d'un domaine provisionnes via `resources/schemas.yml` a la creation du domaine,
  independamment de l'etat du code pipeline.
- `bundle deploy` est idempotent : un schema existant n'est pas ecrase.
- Convention : 3 schemas par domaine - `{domain}_bronze`, `{domain}_silver`, `{domain}_gold`.

### Job de maintenance Delta

VACUUM ne doit pas etre dans le pipeline de donnees. Job dedie, schedule hebdomadaire :

```
${var.env}_maintenance_pipeline
  task: vacuum_all_tables     (VACUUM RETAIN 168 HOURS sur toutes les tables)
  task: optimize_gold_tables  (OPTIMIZE sur les tables Gold si autoOptimize insuffisant)
```

---

## 8. Documentation et workflow de developpement

### Branching strategy

```
main            <- production. Jamais de commit direct. Merge via PR uniquement.
feat/{sujet}    <- nouvelle fonctionnalite
fix/{sujet}     <- correction de bug
docs/{sujet}    <- documentation uniquement
chore/{sujet}   <- maintenance (deps, config, refacto)
```

PR obligatoire avant merge sur `main`. Au moins une review. CI doit passer.

### CI/CD

- `databricks bundle validate -t prod` : execute sur chaque PR.
- Tests unitaires (`pytest`) : executes sur chaque PR.
- Linting et type checking (`ruff`, `mypy`) : executes sur chaque PR.
- Build wheel (`python -m build`) : execute sur merge dans `main`.
- `databricks bundle deploy -t prod` : execute automatiquement sur merge dans `main` (Phase 6+).

### Documentation

- Decisions architecturales significatives -> ADR dans `docs/adr/`.
- Data Contracts formalises en Markdown + eventuellement YAML.
- README toujours a jour (structure du repo, statut des phases, prerequis).
- `CLAUDE.md` a la racine : contexte projet complet, lu en priorite par les assistants LLM
  (Claude, Continue, Copilot) avant toute action sur le projet.

---
*Standards applicables des la Phase 1. A enrichir au fil des phases.*