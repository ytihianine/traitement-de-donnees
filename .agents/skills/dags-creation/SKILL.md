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
2. Sauvegarde temporaire des données
3. Opérations de pre-processing et formalisation
4. Stockage en base de données
5. Supression des données temporaires
6. Création de modèles DBT propres aux besoins métiers

## Définition du dag
Propre à chaque projet.

```python
@dag(
    dag_id=DAG_ID,
    schedule=TIME_SCHEDULER,
    max_active_runs=1,
    max_consecutive_failed_dag_runs=1,
    catchup=False,
    tags=[TAGS],
    description=DESCRIPTION,
    default_args=create_default_args(retries=0),
    params=create_dag_params(
        nom_projet=PROJECT_NAME,
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema=SCHEMA_NAME),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=False, convert_files=False, download_grist_doc=True),
    ),
    on_failure_callback=create_send_mail_callback(mail_status=MailStatus.ERROR),
)
```
## Récupération des jeux de données
L'emplacement des jeux de données est disponibe sur Grist. Il nous indique où se trouve et où stocker les données sources, temporaires et définitives. 

Si la source est S3:

```python
def looking_for_files(
    nom_projet: str,
    dataset_context_repo: DatasetContextRepository = DEFAULT_DATASET_CONTEXT_REPO,
    s3_conn_id: str = DEFAULT_S3_CONN_ID,
    s3_bucket: str = DEFAULT_S3_BUCKET,
) -> PokeReturnValue:
    logging.info(msg=f"Sensor config: mode=reschedule, poke_interval=30, timeout={13 * 60}")

    fs_hook = S3Hook(aws_conn_id=s3_conn_id)
    file_keys = dataset_context_repo.list_source_file_location(nom_projet=PROJECT_NAME)

    missing_keys = [
        key
        for key in file_keys
        if not fs_hook.check_for_key(
            key=key,
            bucket_name=s3_bucket,
        )
    ]

    logging.info(msg=f"Missing S3 keys: {missing_keys}")

    return PokeReturnValue(is_done=not missing_keys)
```

Si la source est Grist alors,
```python
def download_grist_doc_to_s3(
    dataset_name: str,
    grist_host: str = DEFAULT_GRIST_HOST,
    api_token_key: str = GRIST_API_KEY,
    use_proxy: bool = True,
    dag_repo: DagRepository = DEFAULT_DAG_REPO,
    datasetcontext_repo: DatasetContextRepository = DEFAULT_DATASET_CONTEXT_REPO,
    **context,
) -> None:
    """Download SQLite from a specific Grist doc to S3"""
    if should_skip_task(context=context, feature_flag=FeatureFlags.DOWNLOAD_GRIST_DOC):
        return

    dataset_context = datasetcontext_repo.get(nom_projet=PROJECT_NAME, nom_dataset=DATASET_NAME)

    doc_id = dataset_context.src_loc.location
    if doc_id is None:
        raise ValueError(
            f"doc_id is None for dataset {DATASET_NAME} in project {PROJECT_NAME}. Please check the configuration."
        )

    # Download the Grist document
    http_config = ClientConfig()
    if use_proxy:
        http_config = ClientConfig(proxy=PROXY, user_agent=AGENT)

    request_client = RequestsClient(config=http_config)
    grist_client = GristClient(
        http_client=request_client,
        grist_host=GRIST_HOST,
        api_token=Variable.get(key=api_token_key),
    )
    grist_response = grist_client.download_doc(doc_id=doc_id)

    # Export sqlite file to S3
    tmp_loc = dataset_context.tmp_loc
    s3_handler = create_file_handler(
        handler_type=FileHandlerType.S3,
        config=FSConfig(),
    )
    logging.info(f"Exporting file to < {tmp_loc.validate_location} >")
    s3_handler.write(
        file_path=tmp_loc.validate_location,
        content=grist_response.content,
    )
    logging.info(msg="Exported successfully!")
```

## Sauvegarde et supression temporaire
Avant de sauvegarder les données brutes en base de données, nous passons d'abord par une étape intermédiaire. La copie temporaire des tables.
```python
create_tmp_tables(execution_options=execution_options, reset_id_seq=False)
```

Après les étapes de traitement de la donnée éffectués, les données sont ensuite sauvegarder en base de données.
```python
copy_tmp_table_to_real_table(execution_options=execution_options)
```

Enfn, on supprime les tables temporaires créées précédemment.
```python
delete_tmp_tables(execution_options=execution_options)
```

## Créations de modèles DBT
Les modèles DBT vont servir d'outil de traitement de données. Pour chaque modifications voulue, nous allons garder la donnée semi-brute (qui a été légerement traitée) afin de créer de nouvelles tables. 

Un dossier dédié à cette étape. La structure suivante est attendu
```
├── models: dossier avec les modèles
|   ├── model.sql: modèle DBT
|   └── sources.yml: tables SQL sources
└── dbt_project.yml: configuration des modèles
```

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