from dags.sg.dsci.experimentation_ia.config import (
    config_projet_subpath,
    execution_options,
)
from dags.sg.dsci.experimentation_ia.tasks import (
    experimentations,
    referentiels,
    suivi_questionnaire_1,
    suivi_questionnaire_2,
    suivi_questionnaire_2_bis,
    suivi_questionnaire_3,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

nom_projet = "Experimentation IA"

create_etl_dag(
    definition=DagDefinition(
        dag_id="experimentation_ia",
        nom_projet=nom_projet,
        schedule="0 0 * * 1-5",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="assistant_ia"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=True, convert_files=False, download_grist_doc=True),
    ),
    execution_options=execution_options,
    source=EtlSource.GRIST,
    processing_tasks=[
        referentiels,
        experimentations,
        [
            suivi_questionnaire_1,
            suivi_questionnaire_2,
            suivi_questionnaire_2_bis,
            suivi_questionnaire_3,
        ],
    ],
    dbt_project_subpath=config_projet_subpath,
)
