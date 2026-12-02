from dags.cbcm.ref_service_prescripteur.config import execution_options
from dags.cbcm.ref_service_prescripteur.tasks import (
    fetch_from_db,
    grist_source,
    load_to_grist,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

nom_projet = "Données comptable - référentiel"

create_etl_dag(
    definition=DagDefinition(
        dag_id="chorus_service_prescripteur",
        nom_projet=nom_projet,
        schedule="*/7 8-19 * * 1-5",
        tags=("CBCM", "DEV", "CHORUS"),
        description="Traitement du référentiel des services prescripteurs (données comptables)",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="donnee_comptable"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=True, convert_files=False, download_grist_doc=True),
        max_consecutive_failed_dag_runs=2,
    ),
    execution_options=execution_options,
    source=EtlSource.GRIST,
    processing_tasks=[grist_source, fetch_from_db, load_to_grist],
    nom_projet_parent="Données comptable",
)
