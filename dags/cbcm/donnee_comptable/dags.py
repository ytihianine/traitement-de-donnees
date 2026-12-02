from dags.cbcm.donnee_comptable.config import (
    execution_options,
)
from dags.cbcm.donnee_comptable.tasks import (
    datasets_additionnels,
    source_files,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

nom_projet = "Données comptable"

create_etl_dag(
    definition=DagDefinition(
        dag_id="chorus_donnees_comptables",
        nom_projet=nom_projet,
        schedule="*/15 8-19 * * 1-5",
        tags=("CBCM", "DEV", "CHORUS"),
        description="Traitement des données comptables issues de Chorus",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="donnee_comptable"),
        feature_flags=FeatureFlagsEnable(db=True, mail=True, s3=True, convert_files=False, download_grist_doc=False),
    ),
    execution_options=execution_options,
    source=EtlSource.S3_FILES,
    processing_tasks=[source_files, datasets_additionnels],
)
