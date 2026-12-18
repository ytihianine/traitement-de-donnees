# Proposal

## Why

La factory `create_etl_dag` (`modules/infra/airflow/dag_factory.py`) concentre trop de responsabilités : validation des paramètres, récupération des données sources, gestion des snapshots, construction des modèles dbt, maintenance des tables et **actions S3** (archivage `copy_s3_files` et nettoyage `del_s3_files`). En embarquant les actions S3 dans chaque DAG ETL, toute évolution de l'archivage impose de recharger tous les DAG et rend l'archivage peu réutilisable et difficile à superviser de façon homogène. Il faut extraire ces actions S3 dans un DAG dédié, paramétré par identifiant/nom de projet et déclenché par le DAG factory.

## What Changes

- Introduction d'un **nouveau DAG dédié** (`s3_archivage`) qui exécute, dans l'ordre, `copy_s3_files` (archivage `tmp` → destination) puis `del_s3_files` (suppression des fichiers `src` et `tmp`) pour un projet donné, transmis par identifiant ou nom de projet.
- Le DAG dédié est **partagé entre tous les projets** et paramétré à l'exécution : chaque run porte le nom/identifiant du projet à traiter via le `conf` du `TriggerDagRunOperator`.
- Le DAG factory `create_etl_dag` **retire** les étapes `copy_s3_files` et `del_s3_files` de sa chaîne inline et ajoute en fin de chaîne une étape qui **déclenche le DAG dédié**, en lui passant le nom du projet et en attendant sa complétion pour conserver l'ordonnancement actuel (archivage puis nettoyage avant clôture du run).
- Les étapes de récupération des données (`download_grist_doc_to_s3`, `looking_for_files`) restent dans le DAG factory : elles relèvent de la responsabilité "récupération de la donnée", pas de l'archivage S3.

## Capabilities

### New Capabilities
- `s3-file-archivage`: contrat d'archivage et de nettoyage des fichiers S3 d'un projet : copie `tmp` → destination puis suppression des fichiers `src`/`tmp`, exécuté par un DAG dédié et paramétré par nom/identifiant de projet, déclenché par le DAG factory.

### Modified Capabilities
<!-- Aucun spec existant (inventaire `openspec list --specs` vide). -->

## Impact

- **Code modifié** :
  - `modules/infra/airflow/dag_factory.py` (`create_etl_dag`) : retrait de `copy_s3_files`/`del_s3_files` de la chaîne, ajout d'une étape de déclenchement du DAG dédié.
  - `modules/infra/airflow/common_tasks/s3.py` : résolution du nom de projet depuis le `conf` du run pour `copy_s3_files`/`del_s3_files` (le projet est désormais transmis à l'exécution, non plus défini statiquement dans les `params`).
  - `modules/infra/airflow/dag.py` (`AirflowDagRepository.get_project_name`) : prise en compte du `conf` `nom_projet`.
- **Ajout** : nouveau package DAG `dags/applications/s3_archivage/` (`dags.py`, `config.py`, `tasks.py`, `README.md`).
- **Comportement de sortie** : un run du nouveau DAG ETL aboutit via un run du DAG `s3_archivage` (attendu en complétion) au lieu de faire l'archivage/nettoyage inline. Le DAG `s3_archivage` est aussi déclenchable manuellement pour un projet.
- **Systèmes** : MinIO/S3 (connexions et bucket existants), Airflow (nouveau DAG).
