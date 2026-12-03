from dags.applications.clean_system.task import (
    delete_airflow_keys,
    delete_keys_with_date,
    delete_tmp_keys,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.common_tasks.validation import validate_dag_parameters
from modules.infra.airflow.dag_factory import DagDefinition, create_dag

nom_projet = "Nettoyer les systèmes"

create_dag(
    definition=DagDefinition(
        dag_id="nettoyer_les_systemes",
        nom_projet=nom_projet,
        schedule="@daily",
        tags=("SG", "DSCI", "PRODUCTION", "OLD", "S3"),
        description="Pipeline qui nettoie les anciens éléments des systèmes externes.",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="unused"),
        feature_flags=FeatureFlagsEnable(db=True, mail=True, s3=True, convert_files=False, download_grist_doc=True),
        max_consecutive_failed_dag_runs=0,
        mail_on_success=True,
    ),
    steps=[
        validate_dag_parameters,
        [delete_tmp_keys, delete_keys_with_date, delete_airflow_keys],
    ],
)
