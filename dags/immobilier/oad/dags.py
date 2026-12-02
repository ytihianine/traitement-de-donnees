from functools import partial

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import task_group
from airflow.sdk.bases.operator import chain
from dags.immobilier.api_operat.config import dag_id_operat
from dags.immobilier.config import config_projet_subpath
from dags.immobilier.eligibilite_fcu.config import dag_id_fcu
from dags.immobilier.georisques.config import dag_id_georisque
from dags.immobilier.oad.caracteristiques.tasks import (
    oad_carac_to_parquet,
    tasks_oad_caracteristiques,
)
from dags.immobilier.oad.config import dag_id_oad, execution_options, nom_projet_oad
from dags.immobilier.oad.indicateurs.tasks import (
    oad_indic_to_parquet,
    tasks_oad_indicateurs,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag
from modules.infra.mails.default_smtp import MailStatus, create_send_mail_callback


@task_group
def trigger_linked_dags() -> None:
    trigger_fcu_dag = TriggerDagRunOperator(
        task_id="trigger_fcu_dag",
        trigger_dag_id=dag_id_fcu,
    )
    trigger_georisques_dag = TriggerDagRunOperator(
        task_id="trigger_georisques_dag",
        trigger_dag_id=dag_id_georisque,
    )
    trigger_operat_dag = TriggerDagRunOperator(
        task_id="trigger_operat_dag",
        trigger_dag_id=dag_id_operat,
    )

    chain([trigger_fcu_dag, trigger_georisques_dag, trigger_operat_dag])


@task_group
def convert_file_to_parquet() -> None:
    chain(
        [
            oad_carac_to_parquet(),
            oad_indic_to_parquet(),
        ]
    )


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
    processing_tasks=[convert_file_to_parquet, tasks_oad_caracteristiques, tasks_oad_indicateurs],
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
