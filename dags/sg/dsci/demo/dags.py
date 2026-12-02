from dags.sg.dsci.demo.config import config_projet_subpath, dag_id_demo, execution_options, projet_demo
from dags.sg.dsci.demo.tasks import activite, referentiels
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

create_etl_dag(
    definition=DagDefinition(
        dag_id=dag_id_demo,
        nom_projet=projet_demo,
        schedule="0 8-12,14-18 * * 1-5",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="demo"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=True, convert_files=False, download_grist_doc=True),
    ),
    execution_options=execution_options,
    source=EtlSource.GRIST,
    processing_tasks=[
        [referentiels, activite],
    ],
    dbt_project_subpath=config_projet_subpath,
)
