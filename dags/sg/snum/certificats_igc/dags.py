from airflow.sdk import dag
from airflow.sdk.bases.operator import chain
from dags.sg.snum.certificats_igc.config import execution_options
from dags.sg.snum.certificats_igc.tasks import source_files
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.common_tasks.s3 import (
    copy_s3_files,
    del_s3_files,
    looking_for_files,
)
from modules.infra.airflow.common_tasks.sql import (
    copy_tmp_table_to_real_table,
    create_projet_snapshot,
    create_tmp_tables,
    delete_tmp_tables,
    ensure_partition,
)
from modules.infra.airflow.common_tasks.validation import validate_dag_parameters
from modules.infra.airflow.dag import create_dag_params, create_default_args
from modules.infra.mails.default_smtp import MailStatus, create_send_mail_callback

nom_projet = "Certificat IGC"


# Définition du DAG
@dag(
    dag_id="certificats_igc",
    schedule="*/15 8-20 * * 1-5",
    max_active_runs=1,
    max_consecutive_failed_dag_runs=1,
    catchup=False,
    tags=["SG", "SNUM"],
    description="""SG - Certificat IGC""",
    default_args=create_default_args(retries=0),
    params=create_dag_params(
        nom_projet=nom_projet,
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="certificat_igc"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=False, convert_files=False, download_grist_doc=False),
    ),
    on_failure_callback=create_send_mail_callback(mail_status=MailStatus.ERROR),
)
def certificats_igc() -> None:
    """Task order"""
    chain(
        validate_dag_parameters(),
        looking_for_files(nom_projet=nom_projet),
        create_projet_snapshot(),
        create_tmp_tables(execution_options=execution_options, reset_id_seq=False),
        source_files(),
        ensure_partition(execution_options=execution_options),
        copy_tmp_table_to_real_table(execution_options=execution_options),
        copy_s3_files(),
        del_s3_files(),
        delete_tmp_tables(),
    )


certificats_igc()
