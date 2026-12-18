# Proposal

## Why

Les modèles dbt de la dimension `conf_projet` (dans `dags/applications/configuration_projets/models/marts/`) renvoient actuellement **toutes** les lignes de tous les snapshots (`import_timestamp`). La sélection du dernier snapshot est ensuite rejouée dans chaque requête de lecture (`MAX(import_timestamp)` par projet dans `projet.py` et `dataset_context.py`). Cette duplication du filtrage est fragile : les consommateurs doivent tous connaître la règle du "dernier snapshot". Il faut centraliser la règle dans les modèles dbt afin que les dimensionnels ne contiennent que les données du dernier snapshot **terminé** (`is_dag_completed = true`).

## What Changes

- Les 6 modèles `dim_*` (`dim_projet`, `dim_projet_contact`, `dim_projet_documentation`, `dim_dataset`, `dim_dataset_location`, `dim_dataset_column_mapping`) et `source_fichier` ne renvoient que les données du dernier snapshot **terminé** de la configuration des projets : `import_timestamp =` le dernier snapshot avec `is_dag_completed = true` dans `versioning.snapshot`.
- Ajout de la source dbt `versioning/snapshot` dans `models/marts/sources.yml` pour permettre de déterminer le dernier snapshot terminé.
- Suppression du filtrage `import_timestamp = MAX(...)` **dupliqué** dans les requêtes de lecture (`modules/infra/database/repository/projet.py` et `dataset_context.py`), désormais inutile puisque les dimensionnels ne contiennent qu'un seul snapshot.
- Aucun changement de schéma des tables de sortie : les colonnes et types restent identiques.

Note de comportement : dans la chaîne `create_etl_dag`, le `dbt build` s'exécute **avant** `update_projet_snapshot_status` (qui passe `is_dag_completed` à true). Le snapshot fraîchement chargé n'est donc pas encore marqué terminé au moment du build : les dimensionnels exposent le dernier snapshot **précédemment** terminé, et la donnée du run courant devient visible au run suivant.

## Capabilities

### New Capabilities
- `conf-projet-dims`: contrat de lecture des dimensions `conf_projet` : ces modèles exposent exclusivement les données du dernier snapshot terminé de la configuration des projets.

### Modified Capabilities
<!-- Aucun spex existant n'est modifié. -->

## Impact

- **Code modifié** :
  - `dags/applications/configuration_projets/models/marts/dim_projet.sql`
  - `dags/applications/configuration_projets/models/marts/dim_projet_contact.sql`
  - `dags/applications/configuration_projets/models/marts/dim_projet_documentation.sql`
  - `dags/applications/configuration_projets/models/marts/dim_dataset.sql`
  - `dags/applications/configuration_projets/models/marts/dim_dataset_location.sql`
  - `dags/applications/configuration_projets/models/marts/dim_dataset_column_mapping.sql`
  - `dags/applications/configuration_projets/models/marts/source_fichier.sql`
  - `dags/applications/configuration_projets/models/marts/sources.yml`
  - `modules/infra/database/repository/projet.py`
  - `modules/infra/database/repository/dataset_context.py`
- **Comportement de sortie** : les dimensionnels `conf_projet` ne contiennent plus qu'un snapshot. Les requêtes de lecture simplifiées conservent le même résultat (le snapshot unique).
- **Systèmes** : base Postgres `conf_projet` via dbt (`dags/applications/configuration_projets`).
