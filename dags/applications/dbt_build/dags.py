"""Pipeline d'action dédiée au build des modèles dbt d'un projet.

DAG partagé entre tous les projets : le projet, son projet dbt (`dbt_project_subpath`)
et le schéma cible (`prod_schema`) sont portés par le `conf` du run, transmis par la
factory ETL via un `TriggerDagRunOperator`. En l'absence de `conf`, aucun projet dbt
n'est désigné : aucun modèle n'est construit.
"""

from dags.applications.dbt_build.config import dag_id_dbt_build, nom_projet_dbt_build
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.common_tasks.dbt.tasks import dbt_build_models
from modules.infra.airflow.common_tasks.validation import validate_dag_parameters
from modules.infra.airflow.dag_factory import DagDefinition, create_dag

create_dag(
    definition=DagDefinition(
        dag_id=dag_id_dbt_build,
        nom_projet=nom_projet_dbt_build,
        schedule=None,
        tags=("SG", "DSCI", "DBT"),
        description="Build des modèles dbt d'un projet, déclenché par les DAG ETL.",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="dbt_build"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=False, convert_files=False, download_grist_doc=False),
        max_active_runs=1,
    ),
    steps=[
        validate_dag_parameters,
        dbt_build_models,
    ],
)
