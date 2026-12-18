"""Pipeline d'action dédiée à l'archivage et au nettoyage des fichiers S3.

DAG partagé entre tous les projets : le projet à traiter est porté par le `conf`
du run (transmis par la factory ETL via un `TriggerDagRunOperator`). En l'absence
de `conf`, la valeur statique `nom_projet_s3_archivage` ne correspond à aucun
projet : aucune donnée n'est traitée.
"""

from dags.applications.s3_archivage.config import dag_id_s3_archivage, nom_projet_s3_archivage
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.common_tasks.s3 import copy_s3_files, del_s3_files
from modules.infra.airflow.common_tasks.validation import validate_dag_parameters
from modules.infra.airflow.dag_factory import DagDefinition, create_dag

create_dag(
    definition=DagDefinition(
        dag_id=dag_id_s3_archivage,
        nom_projet=nom_projet_s3_archivage,
        schedule=None,
        tags=("SG", "DSCI", "S3", "ARCHIVAGE"),
        description="Archivage puis nettoyage des fichiers S3 d'un projet, déclenché par les DAG ETL.",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="unused"),
        feature_flags=FeatureFlagsEnable(db=False, mail=False, s3=True, convert_files=False, download_grist_doc=False),
        max_active_runs=1,
    ),
    steps=[
        validate_dag_parameters,
        copy_s3_files,
        del_s3_files,
    ],
)
