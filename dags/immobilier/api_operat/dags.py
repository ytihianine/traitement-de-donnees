from datetime import timedelta

from dags.immobilier.api_operat.config import dag_id_operat, execution_options, nom_projet_operat
from dags.immobilier.api_operat.task import output, source
from dags.immobilier.oad.config import nom_projet_oad
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag import create_default_args
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

create_etl_dag(
    definition=DagDefinition(
        dag_id=dag_id_operat,
        nom_projet=nom_projet_operat,
        schedule=None,
        tags=("SG", "SIEP", "PRODUCTION", "BATIMENT", "ADEME"),
        description="Pipeline qui réalise des appels sur l'API Operat (ADEME)",
        dag_status=DagStatus.RUN,
        default_args=create_default_args(retries=1, retry_delay=timedelta(minutes=1)),
        db_params=DBParams(prod_schema="siep"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=True, convert_files=False, download_grist_doc=False),
        mail_on_success=True,
    ),
    execution_options=execution_options,
    source=EtlSource.NONE,
    processing_tasks=[source, output],
    nom_projet_parent=nom_projet_oad,
)
