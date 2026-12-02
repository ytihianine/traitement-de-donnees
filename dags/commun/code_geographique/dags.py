from dags.commun.code_geographique.config import (
    execution_options,
)
from dags.commun.code_geographique.tasks import code_geographique, code_iso, geojson
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

nom_projet = "Code géographique"

create_etl_dag(
    definition=DagDefinition(
        dag_id="informations_geographiques",
        nom_projet=nom_projet,
        schedule="00 00 7 * *",
        tags=("DEV", "COMMUN", "DSCI"),
        description="Récupération des codes géographiques",
        dag_status=DagStatus.DEV,
        db_params=DBParams(prod_schema="commun"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=True, convert_files=False, download_grist_doc=False),
    ),
    execution_options=execution_options,
    source=EtlSource.NONE,
    processing_tasks=[code_geographique, geojson, code_iso],
    refresh_materialized_views=True,
)
