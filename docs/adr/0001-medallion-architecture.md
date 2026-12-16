# ADR 0001 – Architecture Medallion pour Trusted Claims

## Statut
Accepted

## Contexte
Le projet Trusted Claims vise à garantir la fiabilité des données de sinistres et de provisionnement (Banque-Assurance).  
Nous avons besoin d’une architecture claire, maintenable et observable qui sépare :
- l’ingestion brute
- le nettoyage et la qualité
- les données prêtes à la consommation métier

## Décision
Nous adoptons l’architecture **Medallion** (Bronze / Silver / Gold) dans Unity Catalog.

### Couches
| Couche | Schema | Rôle | Exemple de table |
|--------|--------|------|------------------|
| **Bronze** | `bronze_claims` | Ingestion brute (as-is), données synthétiques avec problèmes de qualité volontaires | `claims_raw` |
| **Silver** | `silver_claims` | Nettoyage, typage, déduplication, Expectations, quarantaine | `claims_cleaned` + `claims_quarantine` |
| **Gold** | `gold_claims` | Agrégats métier pour le provisionnement, Data Contract, SLA | `claims_provisions` + `claims_daily_summary` + `open_claims_snapshot` |

### Principes appliqués
- Unity Catalog first
- Nommage conforme aux standards (`{layer}_claims`)
- Données synthétiques légères (1 000 – 5 000 lignes)
- Serverless uniquement (Free Edition)
- Idempotence des transformations
- Préparation pour Expectations, lineage, tags et ownership

## Conséquences
### Positives
- Séparation claire des responsabilités
- Facilite la qualité, l’observabilité et les contrats
- Standard de l’industrie, facile à expliquer et à faire évoluer
- Compatible Free 