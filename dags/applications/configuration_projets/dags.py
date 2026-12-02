from dags.applications.configuration_projets.config import (
    config_projet_subpath,
    execution_options,
)
from dags.applications.configuration_projets.tasks import (
    source_grist,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

nom_projet = "Configuration des projets"

create_etl_dag(
    definition=DagDefinition(
        dag_id="configuration_projets",
        nom_projet=nom_projet,
        schedule="0 0 * * 1-5",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="conf_projet"),
        feature_flags=FeatureFlagsEnable(db=True, mail=True, s3=True, convert_files=False, download_grist_doc=True),
        mail_on_success=True,
    ),
    execution_options=execution_options,
    source=EtlSource.GRIST,
    processing_tasks=[source_grist],
    dbt_project_subpath=config_projet_subpath,
)
