from dags.finances.suivi_budgetaire.config import (
    config_projet_subpath,
    dag_id_suivi_budgetaire,
    execution_options,
    projet_suivi_budgetaire,
)
from dags.finances.suivi_budgetaire.tasks import (
    sources,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

create_etl_dag(
    definition=DagDefinition(
        dag_id=dag_id_suivi_budgetaire,
        nom_projet=projet_suivi_budgetaire,
        schedule="0 0 * * 1-5",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="suivi_budgetaire"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=True, convert_files=False, download_grist_doc=True),
    ),
    execution_options=execution_options,
    source=EtlSource.S3_FILES,
    processing_tasks=[sources],
    dbt_project_subpath=config_projet_subpath,
)
