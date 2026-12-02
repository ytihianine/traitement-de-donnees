from dags.sg.dsci.carte_identite_mef.config import (
    execution_options,
)
from dags.sg.dsci.carte_identite_mef.tasks import (
    budget,
    effectif,
    plafond,
    taux_agent,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

nom_projet = "Carte_Identite_MEF"

create_etl_dag(
    definition=DagDefinition(
        dag_id="carte_identite_mef",
        nom_projet=nom_projet,
        schedule="*/8 8-13,14-19 * * 1-5",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="dsci"),
        feature_flags=FeatureFlagsEnable(db=True, mail=True, s3=True, convert_files=False, download_grist_doc=True),
    ),
    execution_options=execution_options,
    source=EtlSource.GRIST,
    processing_tasks=[
        [effectif, budget, taux_agent, plafond],
    ],
)
