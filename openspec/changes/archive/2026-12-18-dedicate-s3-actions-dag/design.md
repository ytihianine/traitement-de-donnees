# Design

## Context

Voir base de `proposal.md` - Why. La factory `create_etl_dag` (`modules/infra/airflow/dag_factory.py`) enchaîne actuellement, entre autres, `copy_s3_files` (`tmp` → destination) puis `del_s3_files` (suppression `src`/`tmp`), tous deux dans `modules/infra/airflow/common_tasks/s3.py`. Ces tâches résolvent le projet via `dag_repo.get_project_name(context)` → `AirflowDagRepository.get_project_name` (`modules/infra/airflow/dag.py`), qui lit `context["params"]["nom_projet"]`, une valeur statique posée par `create_dag_params`. Un DAG dédié partagé ne peut pas fixer un projet statique : il doit le recevoir à l'exécution. Les contraintes exposées par les specs sont dans `specs/s3-file-archivage/spec.md`.

## Goals / Non-Goals

**Goals:**
- Alléger la factory en extrayant l'archivage/nettoyage S3 vers un DAG dédié, sans changer les DAG ETL existants (aucun `dags.py` métier à modifier).
- Préserver l'ordonnancement actuel : archivage puis nettoyage, terminés avant la clôture du run ETL.
- Rendre le DAG dédié partageable : le projet est transmis à chaque run.
- Conserver le comportement de skip lié au feature flag S3 et au statut `DEV`.

**Non-Goals:**
- Ne déplace PAS les étapes d'ingestion (`download_grist_doc_to_s3`, `looking_for_files`) : elles restent dans la factory (responsabilité "récupération de la donnée").
- Ne change pas le schéma S3 (positions `src`/`tmp`/destination, bucket, connexions).
- Aucun changement de la logique interne de `copy_s3_files`/`del_s3_files`.

## Decisions

### D1. Nouveau package DAG `dags/applications/s3_archivage/`
DAG "action" défini avec `create_dag`, `steps=[validate_dag_parameters, copy_s3_files, del_s3_files]` (ordre imposé par la factory action : copie puis suppression). Structure classique d'un package : `dags.py`, `config.py` (expose `dag_id_s3_archivage`, `nom_projet_s3_archivage`), `tasks.py`, `README.md` (modèle `docs/configuration_projet.md`), `sql/` vide non requis. `db_params` de secours (ex. `DBParams(prod_schema="unused")`) pour satisfaire `validate_dag_parameters`, à l'image de `dags/applications/clean_system`.

### D2. Projet transmis à l'exécution via le `conf` d'un `TriggerDagRunOperator`
Le DAG dédié doit être partagé ; le projet ne peut pas être figé. La factory déclenche le DAG dédié avec `conf={"nom_projet": <projet>}`. Sur le DAG dédié, `nom_projet` est déclaré en `Param` configurable (au lieu d'une valeur statique) pour que le `conf` du run se substitue à la valeur par défaut ; `context["params"]["nom_projet"]` porte alors le projet transmis, `validate_dag_parameters` le valide et `get_project_name` le lit sans modification de `AirflowDagRepository`. Le remplacement du paramètre par le `conf` est un comportement Airflow standard (la configurabilité des `Param`), à confirmer à l'implémentation. *Alternatives écartées :* (a) une nouvelle méthode de dépôt lue depuis `context["dag_run"].conf` — ajoute une surface d'API dupliquée ; (b) un XCom/Variable à l'échelle du run — fugitif et fragile.

### D3. La factory ajoute une étape de déclenchement et retire `copy_s3_files`/`del_s3_files`
`create_etl_dag` importe `dag_id_s3_archivage` et une étape `trigger_s3_archivage()` (buildant un `TriggerDagRunOperator(dag_id=..., conf={"nom_projet": ...}, wait_for_completion=True)` à partir du projet du contexte) et remplace, dans la chaîne, `copy_s3_files, del_s3_files` par cette étape unique. `wait_for_completion=True` (ou mode deferrable en variante) garantit que le run ETL attend l'archivage/nettoyage avant de se clôturer, préservant l'ordonnancement. *Alternative écartée :* exiger un `final_tasks=[...]` par DAG métier — imposerait la migration de chaque `dags.py`.

### D4. Option d'exclusion `with_s3_archivage: bool = True`
Nouveau paramètre optionnel de `create_etl_dag`, défaut `True` (comportement inchangé). Un DAG ETL peut le passer à `False` pour ne pas déclencher le DAG dédié (spec "Project sans étape d'archivage"). Le skip par feature flag S3 / statut `DEV` reste géré à l'intérieur du DAG dédié par `copy_s3_files`/`del_s3_files` via `should_skip_task` (spec "Skip de l'archivage").

## Risks / Trade-offs

- **Écart Airflow sur le remplacement du `Param` par le `conf`** (D2, D3) → Valider le comportement sur un run de test (`dags/dag_verification`) pendant l'implémentation ; sinon basculer sur une méthode de dépôt lisant `dag_run.conf`.
- **`wait_for_completion` occupe un slot worker pendant le run S3** → acceptable (runs courts, `max_active_runs=1` par DAG) ; basculer sur un opérateur deferrable si la contention devient un problème mesuré.
- **DAG partagé, exécutions concurrentes entre projets** → `max_active_runs` du DAG dédié et la résolution du projet par run évitent les croisements ; chaque run agit sur ses propres positions S3 `src`/`tmp`.
- **Régressions de migration** → les DAG métier ne changent pas (D3 automatise le remplacement dans la factory) ; vérifier la liste des DAG produits par `openspec`/`dag bag` après coup.
