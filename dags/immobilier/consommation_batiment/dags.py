from dags.immobilier.config import config_projet_subpath
from dags.immobilier.consommation_batiment.config import (
    dag_id_osfi,
    execution_options,
    nom_projet_osfi,
)
from dags.immobilier.consommation_batiment.tasks import (
    additionnal_files,
    convert_file_to_parquet,
    source_files,
)
from dags.immobilier.oad.config import nom_projet_oad
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

create_etl_dag(
    definition=DagDefinition(
        dag_id=dag_id_osfi,
        nom_projet=nom_projet_osfi,
        schedule="*/15 8-19 * * 1-5",
        tags=("SG", "SIEP", "PRODUCTION", "BATIMENT", "CONSOMMATION"),
        description="Pipeline de traitement des données de consommation des bâtiments. Source des données: OSFI",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="siep"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=True, convert_files=True, download_grist_doc=False),
    ),
    execution_options=execution_options,
    source=EtlSource.S3_FILES,
    processing_tasks=[convert_file_to_parquet, source_files, additionnal_files],
    nom_projet_parent=nom_projet_oad,
    refresh_materialized_views=True,
    dbt_project_subpath=config_projet_subpath,
)
