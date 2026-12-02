from dags.sg.dsci.accompagnements_dsci.config import (
    config_projet_subpath,
    execution_options,
)
from dags.sg.dsci.accompagnements_dsci.tasks import (
    bilaterales,
    conseil_interne,
    correspondant,
    dsci,
    mission_innovation,
    referentiels,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

nom_projet = "Accompagnements DSCI"

create_etl_dag(
    definition=DagDefinition(
        dag_id="accompagnements_dsci",
        nom_projet=nom_projet,
        schedule="0 8-13,14-19 * * 1-5",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="activite_dsci"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=True, convert_files=False, download_grist_doc=True),
    ),
    execution_options=execution_options,
    source=EtlSource.GRIST,
    processing_tasks=[
        [
            referentiels,
            bilaterales,
            correspondant,
            dsci,
            mission_innovation,
            conseil_interne,
        ],
    ],
    dbt_project_subpath=config_projet_subpath,
)
