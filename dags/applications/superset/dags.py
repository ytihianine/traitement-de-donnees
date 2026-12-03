from functools import partial

from dags.applications.superset.tasks import sync_dataset_columns, update_admin_ownership
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.common_tasks.validation import validate_dag_parameters
from modules.infra.airflow.dag_factory import DagDefinition, create_dag

nom_projet = "Superset opérations"

create_dag(
    definition=DagDefinition(
        dag_id="superset_operations",
        nom_projet=nom_projet,
        schedule="0 0,12 * * 1-5",
        tags=("SG", "DSCI", "RECETTE", "SUPERSET", "DATABASE"),
        description="Pipeline qui réalise différentes opérations sur Superset",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="superset", tmp_schema="tmp_superset"),
        feature_flags=FeatureFlagsEnable(db=True, mail=True, s3=True, convert_files=False, download_grist_doc=False),
        max_consecutive_failed_dag_runs=0,
        mail_on_success=True,
    ),
    steps=[
        validate_dag_parameters,
        partial(update_admin_ownership, db_conn_id="db_config_superset"),
        sync_dataset_columns,
    ],
)
