from functools import partial

from airflow.sdk import XComArg
from dags.dge.carto_rem.grist.config import execution_options
from dags.dge.carto_rem.grist.tasks import (
    referentiels,
    source_grist,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.common_tasks.grist import download_grist_doc_to_s3
from modules.infra.airflow.common_tasks.projet import get_projet_datasets_context
from modules.infra.airflow.common_tasks.s3 import (
    copy_s3_files,
    copy_staging_to_prod,
    del_iceberg_staging_table,
    del_s3_files,
)
from modules.infra.airflow.common_tasks.sql import create_projet_snapshot
from modules.infra.airflow.common_tasks.validation import validate_dag_parameters
from modules.infra.airflow.dag_factory import DagDefinition, create_dag

nom_projet = "Cartographie rémunération - Grist"


def copy_staging_tables_to_prod() -> XComArg:
    """Copie chaque table de staging vers la prod (une tâche mappée par dataset du projet)."""
    return copy_staging_to_prod.expand(dataset_context=get_projet_datasets_context())


create_dag(
    definition=DagDefinition(
        dag_id="cartographie_remuneration_grist",
        nom_projet=nom_projet,
        schedule="*/8 8-20 * * 1-5",
        tags=("DGE", "RH"),
        description="DGE - Cartographie rémunération",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="cartographie_remuneration"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=False, convert_files=False, download_grist_doc=True),
    ),
    steps=[
        validate_dag_parameters,
        partial(create_projet_snapshot, nom_projet="Cartographie rémunération"),
        del_iceberg_staging_table,
        partial(download_grist_doc_to_s3, dataset_name="grist_doc"),
        [referentiels, source_grist],
        copy_staging_tables_to_prod,
        del_iceberg_staging_table,
        partial(copy_s3_files, execution_options=execution_options),
        partial(del_s3_files, execution_options=execution_options),
    ],
)
