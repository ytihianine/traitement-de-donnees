---
name: dags-creation
description: Utilisation de l'IA pour automatiser la création de dags.
---

Un dag est une sucession de tâches ordonnées. A chaque exécution d'un DAG, les tâches vont réaliser le processus ETLT (Extract, Pré-Transform, Load, Transform).
Les tâches peuvent être des opérations de processing, des copies, supressions et autres.

# Utilisation du skill
Le skill est utilisé lorsqu'un besoin métier a été ciblé et que nous souhaitons mettre en place une solution au problème.

## Pipeline
La pipeline générale de tout projet se déroule ainsi:
1. Récupération des données brutes
2. Opérations de pre-processing et normalisation
3. Sauvegarde temporaire des données
4. Stockage en base de données
5. Supression des données temporaires
6. Création de modèles DBT propres aux besoins métiers

## Architecture du projet
L'architecture du projet doit être construit de la sorte: [architecture](../../../docs/convention.md#dags)

## Définition du dag
Propre à chaque projet.
Se référer à la doc dans: [docs/dags.md](../../../docs/dags.md#structure-des-paramètres)


## Récupération des jeux de données
Le procédé d'extraction et d'intégration de la donnée est disponibe sur Grist.Nous pourrons donc savoir où se trouve et où stocker les données sources, temporaires et définitives.

Voici les credentials nécessaires afin d'accéder à Grist par API. 
  - `grist_host`: le login pour pouvoir se connecter à l'API
  - `api_token_key`: clé qui donne accès à l'API de Grist
  - `dag_repo`: indique le dossier recherché
  - `datasetcontext_repo`: indique le projet en base de données

Maintenant, les chemins de récupération de la donnée source, de stockage temporaire et final sont connus.
  - Si la source est S3:
    ```python
    looking_for_files(nom_projet=definition.nom_projet)
    ```
    Pour pouvoir accéder à S3 et récupérer les jeux de données, ces paramètres sont requis.
      - `nom_projet`: le nom du prjet
      - `dataset_context_repo`: les paramètres afin de trouver l'emplacement du projet dans S3
      - `s3_conn_id`: Identifiant de connexion à S3
      - `s3_bucket`: nom de l'emplacement de stockage

  - Si la source est Grist, il faut copier les données dans S3.
    ```python
    download_grist_doc_to_s3(dataset_name=GRIST_DATASET_NAME)
    ```
    
## Normalisation des données
Cette étape consiste à exécuter des fonctions de processing générales qui vont pouvoir s'appliquer à tous type de projets (typage des données, traitement des variables adapté selon le type...) afin d'avoir des données légerement traités prêtes à être sauvegarder en base de données.
Pour ce faire, il faut:
- Analyser les fichiers récupérés sur Grist
- Appliquer les fonctions de normalisation et de traitement
- Définir les tables pour la base de donnée

### Les fonctions de processing
  Pour chaque tâche, est associé une fonction de processing. La tâche est composé de 2 paramètres, une liste de toutes les tables présentes dans la base de donné ainsi que d'un object de type PipelineDescriptor. Cet object possède ces arguments:
  - `input_datasets`: Un dataset parmi ceux déclaré dans `execution_options`. 
  - `output_dataset`: Le dataset résultant de l'opération de traitement
  - `operatadd_metadataion`: la fonction de processing
  - `add_metadata`: par défaut "True"
  - `use_input_results_as_operation_args`: par défaut "True



## Sauvegarde et supression temporaire
Avant de sauvegarder les données brutes en base de données, les données sont stockées temporairement tant que toutes les étapes de traitement ne sont pas finalisées.

### A laisser dans l'exemple final

```python
create_tmp_tables(execution_options=execution_options, reset_id_seq=False)
```
```python
copy_tmp_table_to_real_table(execution_options=execution_options)
```
```python
delete_tmp_tables(execution_options=execution_options)
```

## Créations de modèles DBT
Les modèles DBT vont servir d'outils de traitement de données. Pour chaque modifications voulues, nous allons garder la donnée semi-brute (qui a été légerement traitée) afin de créer de nouvelles tables. 

La structure suivante est attendue. 
```
├── models: dossier avec les modèles
|   ├── models_theme1: dossier avec un thème métier
|   |    └── model.sql: modèle DBT répondant à un besoin du thème 1
|   ├── models_theme2: dossier avec un autre thème métier
|   |    └── model.sql: modèle DBT répondant à un besoin du thème 2
|   └── sources.yml: tables SQL sources
└── dbt_project.yml: configuration des modèles
```
Se référer à [docs/convention.md](../../../docs/convention.md#modèles-dbt) pour la conception des modèles.

## Vérifications

Vérifications obligatoires:
- Validité des paramètres du dag
  ```python
  validate_dag_parameters()
  ```
- Capture du projet initial pour détecter les modifications
  ```python
  create_project_snapshot()
  ```
- Partitionnement des tables
  ```python
  ensure_partition()
  ```
- Mise à jour des valeurs du snapshot lorsque le DAG a été exécuté
  ```python
  update_project_snapshot_status()
  ```

## Exemple de dag
Un exemple de création de dag est displonible ici [docs/dags](../../../docs/dags.md#exemple-complet-de-dag)