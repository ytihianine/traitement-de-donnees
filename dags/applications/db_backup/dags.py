from datetime import timedelta
from functools import partial

from dags.applications.db_backup.config import execution_options
from dags.applications.db_backup.tasks import export_databases
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.common_tasks.s3 import (
    copy_s3_files,
    del_s3_files,
)
from modules.infra.airflow.common_tasks.validation import validate_dag_parameters
from modules.infra.airflow.dag_factory import DagDefinition, create_dag

nom_projet = "Sauvegarde databases"

create_dag(
    definition=DagDefinition(
        dag_id="sauvegarde_database",
        nom_projet=nom_projet,
        schedule=timedelta(hours=12),
        tags=("SG", "DSCI", "RECETTE", "SAUVEGARDE", "DATABASE"),
        description="Pipeline qui réalise des sauvegarde de la base de données",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="unused"),
        feature_flags=FeatureFlagsEnable(db=True, mail=True, s3=True, convert_files=False, download_grist_doc=False),
        max_consecutive_failed_dag_runs=0,
        mail_on_success=True,
    ),
    steps=[
        validate_dag_parameters,
        export_databases,
        copy_s3_files,
        partial(del_s3_files, execution_options=execution_options),
    ],
)
