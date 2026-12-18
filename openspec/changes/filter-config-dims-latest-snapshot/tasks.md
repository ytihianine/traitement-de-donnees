# Tasks

## 1. Source dbt et macro partagée

- [ ] 1.1 Ajouter la source `versioning` (schéma `versioning`, table `snapshot`) dans `dags/applications/configuration_projets/models/marts/sources.yml` et vérifier que `openspec validate —change filter-config-dims-latest-snapshot` passe et que `sources.yml` est YAML valide (`python -c "import yaml,sys; yaml.safe_load(open('dags/applications/configuration_projets/models/marts/sources.yml'))"`).
- [ ] 1.2 Créer la macro `latest_completed_import_timestamp()` dans `dags/applications/configuration_projets/models/macros/latest_completed_snapshot.sql` renvoyant la sous-requête scalaire du dernier snapshot terminé (`max(import_timestamp)` de `versioning.snapshot` scoped au projet `Configuration des projets`, `is_dag_completed`) et vérifier que la macro est chargée par le projet (`dbt parse --project-dir dags/applications/configuration_projets` ou équivalent `dbt run --vars` sans erreur de macro inconnue).

## 2. Filtrage des modèles dbt

- [ ] 2.1 Ajouter `where p.import_timestamp = {{ latest_completed_import_timestamp() }}` dans `dim_projet.sql` et vérifier que le modèle répond à la spec `conf-projet-dims` (seul dernier snapshot terminé).
- [ ] 2.2 Ajouter le même filtre dans `dim_projet_contact.sql` et vérifier la cohérence avec `dim_projet`.
- [ ] 2.3 Ajouter le même filtre dans `dim_projet_documentation.sql` et vérifier la cohérence avec `dim_projet`.
- [ ] 2.4 Ajouter le même filtre dans `dim_dataset.sql` et vérifier la cohérence avec `dim_projet`.
- [ ] 2.5 Ajouter le même filtre dans `dim_dataset_location.sql` et vérifier la cohérence avec `dim_projet`.
- [ ] 2.6 Ajouter le même filtre dans `dim_dataset_column_mapping.sql` et vérifier la cohérence avec `dim_projet`.
- [ ] 2.7 Remplacer le CTE `latest_import_timestamp` de `source_fichier.sql` par le filtre `{{ latest_completed_import_timestamp() }}` et vérifier la cohérence temporelle avec `dim_projet`.
- [ ] 2.8 Vérifier l'ensemble via un `dbt build --project-dir dags/applications/configuration_projets` (ou équivalent dans le DAG `configuration_projets`) et contrôler que chaque `dim_*`/`source_fichier` ne contient que le dernier snapshot terminé (ex. `select count(distinct import_timestamp) from conf_projet.dim_projet` = 1).

## 3. Simplification des requêtes de lecture

- [ ] 3.1 Retirer le fichier filtré `import_timestamp = (SELECT MAX(...))` et l'`ORDER BY import_timestamp DESC LIMIT 1` de `get`, `get_list_contact`, `get_list_documentation`, `get_projet_location` dans `modules/infra/database/repository/projet.py` et vérifier que ces fonctions renvoient les mêmes résultats sur un dimensionnel déjà restreint.
- [ ] 3.2 Retirer le filtrage `import_timestamp = (SELECT MAX(...))` de `get_list`, `get` et `get_list_column_mapping` dans `modules/infra/database/repository/dataset_context.py` et vérifier la cohérence des résultats sur le snapshot exposé.
- [ ] 3.3 Vérifier que `get` (par nom de projet) renvoie bien le projet attendu via un jeu de données de test et que les signatures/retours des fonctions restent inchangés (`pytest` des tests existants de `modules/infra/database`, sinon test manuel d'import sans erreur).

## 4. Documentation

- [ ] 4.1 Mettre à jour `dags/applications/configuration_projets/readme.md` (et, si pertinent, la description du DAG) pour documenter que les dimensionnels `conf_projet` n'exposent que le dernier snapshot terminé et que la donnée d'un run devient visible au run suivant, et vérifier la cohérence du texte avec la spec `conf-projet-dims`.

## Workflow follow-up

- Lancer `make run-pre-commit` (ou `pre-commit run --all-files`) avant de terminer.
- Archiver le changement `filter-config-dims-latest-snapshot` après validation de l'implémentation.
- Vérifier le résultat archive (`openspec archive` puis relecture).
