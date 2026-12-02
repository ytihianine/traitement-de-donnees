from dags.immobilier.oad.config import nom_projet_oad
from dags.immobilier.pac_rcu.config import (
    dag_id_pac_rcu,
    execution_options,
    nom_projet_pac_rcu,
)
from dags.immobilier.pac_rcu.tasks import (
    source_files,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

create_etl_dag(
    definition=DagDefinition(
        dag_id=dag_id_pac_rcu,
        nom_projet=nom_projet_pac_rcu,
        schedule="*/15 8-19 * * 1-5",
        tags=("SG", "SIEP", "PRODUCTION", "BATIMENT"),
        description="Traitement du suivi des études PAC / RCU",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="siep"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=True, convert_files=True, download_grist_doc=False),
    ),
    execution_options=execution_options,
    source=EtlSource.S3_FILES,
    processing_tasks=[source_files],
    nom_projet_parent=nom_projet_oad,
)
