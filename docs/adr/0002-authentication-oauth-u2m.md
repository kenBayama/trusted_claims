# ADR 0002 – Authentification OAuth U2M pour le développement et les Asset Bundles

**Statut** : Accepté  
**Date** : 2026-12-23  
**Contexte** : Databricks Free Edition (Serverless)

## Contexte
Le projet Trusted Claims est développé sur Databricks Free Edition.  
Nous avons besoin d’authentifier le Databricks CLI et les Databricks Asset Bundles.

## Options évaluées

### Option 1 – Service Principal + OAuth M2M
- **Avantages** : Recommandé en production pour les scénarios unattended.
- **Inconvénients** : Non viable en Free Edition (pas d’accès à l’Account Console, impossibilité de gérer correctement les Service Principals Databricks-managed).
- **Décision** : Rejeté

### Option 2 – Personal Access Token (PAT)
- **Avantages** : Simple à générer.
- **Inconvénients** : Considéré comme legacy par Databricks. Tokens long-lived, risque de sécurité plus élevé, pas de rotation automatique.
- **Décision** : Rejeté

### Option 3 – OAuth U2M
- **Avantages** :
  - Recommandation officielle Databricks pour les scénarios attended (CLI, Bundles, développement local).
  - Tokens courts (1h) + refresh automatique.
  - Stockage sécurisé (OS keychain).
  - Compatible Free Edition.
- **Inconvénients** : Nécessite une interaction navigateur initiale (acceptable pour un POC / développement).
- **Décision** : **Retenu**

## Décision
Nous utilisons **OAuth U2M** pour :
- Databricks CLI
- Databricks Asset Bundles (`databricks bundle deploy`, `run`, etc.)
- Toute automatisation locale pendant le POC

## Conséquences
- Authentification via `databricks auth login --host <workspace-url>`
- Profils stockés dans `~/.databrickscfg` (sans secret)
- Tokens gérés automatiquement par le CLI
- Documenté dans le README et les standards

## Références
- [Databricks – Authentication for Asset Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/authentication)
- [Databricks – OAuth U2M](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-u2m)
- [ADR 0001 - Architecture Medallion pour Trusted Claims](0001-medallion-architecture.md) 