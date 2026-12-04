from functools import partial

from airflow.providers.standard.operators.empty import EmptyOperator
from dags.immobilier.config import config_projet_subpath
from dags.immobilier.oad.config import dag_id_oad, execution_options, nom_projet_oad
from dags.immobilier.oad.tasks import source_oad, trigger_linked_dags
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag
from modules.infra.mails.default_smtp import MailStatus, create_send_mail_callback

create_etl_dag(
    definition=DagDefinition(
        dag_id=dag_id_oad,
        nom_projet=nom_projet_oad,
        schedule="*/15 6-22 * * 1-5",
        tags=("DEV", "SG", "SIEP", "MMSI", "OAD"),
        description="Traitement des données de l'immobilier. Base",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="siep"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=True, convert_files=True, download_grist_doc=False),
    ),
    execution_options=execution_options,
    source=EtlSource.S3_FILES,
    processing_tasks=[source_oad],
    refresh_materialized_views=True,
    dbt_project_subpath=config_projet_subpath,
    final_tasks=[
        # Le mail de succès est envoyé avant de déclencher les DAGs liés.
        partial(
            EmptyOperator,
            task_id="end_task",
            on_success_callback=create_send_mail_callback(mail_status=MailStatus.SUCCESS),
        ),
        trigger_linked_dags,
    ],
)
