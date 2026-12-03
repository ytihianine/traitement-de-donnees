from dags.dge.carto_rem.fichiers.config import config_projet_subpath, execution_options, projet_dge_remuneration
from dags.dge.carto_rem.fichiers.tasks import (
    source_files,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

create_etl_dag(
    definition=DagDefinition(
        dag_id="cartographie_remuneration",
        nom_projet=projet_dge_remuneration,
        schedule="*/15 8-20 * * 1-5",
        tags=("DGE", "RH"),
        description="DGE - Cartographie rémunération",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="cartographie_remuneration"),
        feature_flags=FeatureFlagsEnable(db=True, mail=True, s3=True, convert_files=False, download_grist_doc=False),
    ),
    execution_options=execution_options,
    source=EtlSource.S3_FILES,
    processing_tasks=[source_files],
    dbt_project_subpath=config_projet_subpath,
)
