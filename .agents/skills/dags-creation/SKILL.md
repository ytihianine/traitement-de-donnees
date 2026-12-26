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
Le procédé d'extraction et d'intégration de la donnée est indiqué dans la base de donnée. 
Les credentials nous donne accès à cette base de données. Ils sont situés dans le fichier `.env` dans les sous-dossier propres à chaque projet (dags/projet1/.env). La classe PgAdapter() elle, permet de se déplacer, lire et modifier la donnée dans la base.
Exemple: [consommation_batiment](../../../dags/immobilier/consommation_batiment)

Les informations nécessaires sont dans la table `dim_dataset_location` du schéma `conf_projet` de la base `data_store`. Par exemple un projet sur l'immobilier, base(data_store)/schema(conf_projet)/table(dim_dataset_location).

Dans cette table, les informations importantes sont :
- la colonne projet. Contient l'intitulé du projet. Utilisé pour requêter afin de trouver le projet souhaité
- la colonne dataset. 
- la colonne stage. L'étape ( Source, Temporaire, Destination)
- la colonne type_location. Détail de l'emplacement (S3, Grist, BDD...)
- la colonne localisation. Contient le chemin exact pour accéder aux données.

Si un des emplacements est Grist, la classe suiante `GristClient` [grist/endpoits.py](../../../modules/infra/grist/client.py) nous permet de nous déplacer et d'effectuer des opérations sur Grist via API. 
Le fichier suivant, nous donne toutes les classes utiles afin de se déplacer, faire des opérations dans l'API: [grist/endpoits.py](../../../modules/infra/grist/endpoints.py).
``` python
  grist_client = GristClient(
        http_client=request_client, #requete http
        grist_host=grist_host, # le host
        api_token=Variable.get(key=api_token_key), #clé API
    ) 
```

    
## Normalisation des données
Cette étape consiste à exécuter des fonctions de processing générales qui vont pouvoir s'appliquer à tous type de projets (typage des données, traitement des variables adapté selon le type...) afin d'avoir des données légerement traitées prêtes à être sauvegarder en base de données.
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