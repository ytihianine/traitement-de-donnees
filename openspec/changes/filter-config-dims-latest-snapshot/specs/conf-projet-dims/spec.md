# Spec Delta

## Purpose

Contrat de lecture des dimensionnels `conf_projet` : ils n'exposent que les données du dernier snapshot terminé de la configuration des projets.

## ADDED Requirements

### Requirement: Exposer uniquement le dernier snapshot terminé
Les modèles dimensionnels `conf_projet` (`dim_projet`, `dim_projet_contact`, `dim_projet_documentation`, `dim_dataset`, `dim_dataset_location`, `dim_dataset_column_mapping`) ainsi que `source_fichier` DOIVENT ne contenir que les lignes du dernier snapshot de la configuration des projets dont le statut est terminé (`is_dag_completed = true`, résolu via `versioning.snapshot`).

#### Scenario: Des snapshots terminés existent
- **GIVEN** plusieurs snapshots de configuration, dont certains `is_dag_completed = true` et d'autres non
- **WHEN** les modèles `conf_projet` sont construits
- **THEN** ils doivent contenir uniquement les lignes portant l'`import_timestamp` du snapshot terminé le plus récent

#### Scenario: Un snapshot en cours n'est pas exposé
- **GIVEN** un snapshot fraîchement chargé dont `is_dag_completed = false`
- **WHEN** les modèles sont construits avant que cette configuration ne soit marquée terminée
- **THEN** le snapshot récent non terminé ne doit pas apparaitre, et c'est le dernier snapshot terminé antérieur qui est exposé

#### Scenario: Aucun snapshot terminé
- **GIVEN** aucun snapshot de configuration n'a `is_dag_completed = true`
- **WHEN** les modèles `conf_projet` sont construits
- **THEN** ils doivent être vides

### Requirement: Détermination cohérente du snapshot
Tous les modèles `conf_projet` DOIVENT déterminer le "dernier snapshot terminé" selon la même règle (le snapshot le plus récent de la configuration via son `id_projet`, filtré sur `is_dag_completed = true`), afin que chaque modèle expose le même instant de la configuration.

#### Scenario: Cohérence entre modèles
- **GIVEN** un dernier snapshot terminé d'`import_timestamp` donné
- **WHEN** plusieurs modèles `conf_projet` sont interrogés
- **THEN** chaque modèle doit refléter des données issues de ce même snapshot
