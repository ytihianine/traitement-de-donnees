from dags.immobilier.eligibilite_fcu.config import (
    dag_id_fcu,
    execution_options,
    nom_projet_fcu,
)
from dags.immobilier.eligibilite_fcu.task import (
    bien_localisation,
    process_fcu_result,
)
from dags.immobilier.oad.config import nom_projet_oad
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

create_etl_dag(
    definition=DagDefinition(
        dag_id=dag_id_fcu,
        nom_projet=nom_projet_fcu,
        schedule=None,
        tags=("SG", "SIEP", "PRODUCTION", "BATIMENT", "FCU"),
        description="Récupérer pour chaque bâtiment son éligibilité au réseau Franche Chaleur Urbaine (FCU)",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="siep"),
        feature_flags=FeatureFlagsEnable(db=True, mail=True, s3=True, convert_files=False, download_grist_doc=False),
        mail_on_success=True,
    ),
    execution_options=execution_options,
    source=EtlSource.NONE,
    processing_tasks=[bien_localisation, process_fcu_result],
    nom_projet_parent=nom_projet_oad,
)
