from dags.sg.sircom.tdb_interne.config import (
    execution_options,
)
from dags.sg.sircom.tdb_interne.tasks import (
    abonnes_visites,
    budget,
    enquetes,
    metiers,
    ressources_humaines,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

nom_projet = "TdB interne - SIRCOM"

create_etl_dag(
    definition=DagDefinition(
        dag_id="tdb_sircom",
        nom_projet=nom_projet,
        schedule="*/15 8-13,14-19 * * 1-5",
        tags=("SG", "SIRCOM", "PRODUCTION", "TABLEAU DE BORD"),
        description="Pipeline qui scanne les nouvelles données dans Grist pour actualiser le tableau de bord du SIRCOM",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="sircom"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=True, convert_files=False, download_grist_doc=True),
        max_consecutive_failed_dag_runs=2,
    ),
    execution_options=execution_options,
    source=EtlSource.GRIST,
    processing_tasks=[abonnes_visites, budget, enquetes, metiers, ressources_humaines],
)
