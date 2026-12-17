# ADR 0001 - Architecture Medallion pour Trusted Claims

## Statut
Accepted

## Contexte
Le projet Trusted Claims vise a garantir la fiabilite des donnees de sinistres et de provisionnement (Banque-Assurance).
Nous avons besoin d'une architecture claire, maintenable et observable qui separe :
- l'ingestion brute
- le nettoyage et la qualite
- les donnees pretes a la consommation metier

## Decision
Nous adoptons l'architecture **Medallion** (Bronze / Silver / Gold) dans Unity Catalog.

### Couches
| Couche | Schema | Role | Exemple de table |
|--------|--------|------|------------------|
| **Bronze** | `claims_bronze` | Ingestion brute (as-is), donnees synthetiques avec problemes de qualite volontaires | `claims_raw` |
| **Silver** | `claims_silver` | Nettoyage, typage, deduplication, Expectations, quarantaine | `claims_cleaned` + `claims_quarantine` |
| **Gold** | `claims_gold` | Agregats metier pour le provisionnement, Data Contract, SLA | `claims_provisions` + `claims_daily_summary` + `open_claims_snapshot` |

### Principes appliques
- Unity Catalog first
- Nommage conforme aux standards (`{domain}_{layer}`, ex: `claims_bronze`)
- Donnees synthetiques legeres (1 000 - 5 000 lignes)
- Serverless uniquement (Free Edition)
- Idempotence des transformations
- Preparation pour Expectations, lineage, tags et ownership

## Consequences
### Positives
- Separation claire des responsabilites par couche
- Facilite la qualite, l'observabilite et les contrats de donnees
- Standard de l'industrie, facile a expliquer et a faire evoluer en production
- Compatible Free Edition (volumes reduits, Serverless uniquement)
- Lineage naturel entre couches, observable nativement via Unity Catalog

### Negatives / Risques
- Latence supplementaire liee aux 3 couches (acceptable pour le cas d'usage batch T+1)
- Cout de stockage legerement superieur (3 tables au lieu d'1 par domaine)
- Complexite de maintenance si les schemas evoluent frequemment (mitigation : `overwriteSchema`)

## Alternatives considerees

### 1. Architecture Lambda (batch + streaming)
**Rejetee** : aucun besoin de streaming en temps reel pour le provisionnement de sinistres.
La latence batch (T+1) est suffisante et la complexite operationnelle serait disproportionnee.

### 2. Architecture Kappa (streaming seul)
**Rejetee** : meme raison que Lambda. Le cout du streaming continu est incompatible
avec l'objectif < 30 EUR defini dans `docs/cost-rules.md`.

### 3. Architecture flat (une seule couche)
**Rejetee** : aucune separation entre donnees brutes, nettoyees et agregees.
Impossible de tracer l'origine des anomalies, pas de quarantaine, pas d'idempotence garantie.

### 4. Data Vault 2.0
**Rejetee** : surcout de modelisation (hubs, satellites, links) disproportionne
pour le volume et la simplicite du domaine sinistres. Medallion est suffisant et plus lisible.