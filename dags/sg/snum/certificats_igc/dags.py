from dags.sg.snum.certificats_igc.config import execution_options
from dags.sg.snum.certificats_igc.tasks import source_files
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

nom_projet = "Certificat IGC"

create_etl_dag(
    definition=DagDefinition(
        dag_id="certificats_igc",
        nom_projet=nom_projet,
        schedule="*/15 8-20 * * 1-5",
        tags=("SG", "SNUM"),
        description="SG - Certificat IGC",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="certificat_igc"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=False, convert_files=False, download_grist_doc=False),
    ),
    execution_options=execution_options,
    source=EtlSource.S3_FILES,
    processing_tasks=[source_files],
)
