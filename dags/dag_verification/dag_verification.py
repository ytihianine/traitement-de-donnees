from functools import partial

from dags.dag_verification.config import nom_projet, nom_projet_test
from dags.dag_verification.tasks import (
    check_dag,
    check_dataset,
    check_db_interface,
    check_fs_interface,
    check_grist,
    check_http_interface,
    check_iceberg_catalog,
    check_pipeline,
    check_projet,
    check_smtp,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.common_tasks.validation import validate_dag_parameters
from modules.infra.airflow.dag_factory import DagDefinition, create_dag

create_dag(
    definition=DagDefinition(
        dag_id="dag_verification",
        nom_projet=nom_projet,
        schedule=None,
        tags=("SG", "Vérification"),
        description="Dag de vérification.",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="iceberg"),
        feature_flags=FeatureFlagsEnable(db=True, mail=True, s3=True, convert_files=True, download_grist_doc=True),
    ),
    steps=[
        validate_dag_parameters,
        [
            check_dag,
            check_projet,
            partial(check_dataset, nom_projet=nom_projet_test),
            check_pipeline,
            check_db_interface,
            check_fs_interface,
            check_iceberg_catalog,
            check_grist,
            check_http_interface,
            check_smtp,
        ],
    ],
)
