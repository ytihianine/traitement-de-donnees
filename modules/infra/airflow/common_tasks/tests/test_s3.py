from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.common_tasks.s3 import copy_s3_files, del_s3_files
from modules.infra.airflow.common_tasks.validation import validate_dag_parameters
from modules.infra.airflow.dag_factory import DagDefinition, create_dag


def test_s3_archivage_orders_copy_before_delete() -> None:
    """Le DAG dédié S3 archive (`copy_s3_files`) avant de nettoyer (`del_s3_files`)."""
    dag = create_dag(
        definition=DagDefinition(
            dag_id="s3_archivage",
            nom_projet="Archivage S3",
            schedule=None,
            db_params=DBParams(prod_schema="unused"),
            feature_flags=FeatureFlagsEnable(
                db=False, mail=False, s3=True, convert_files=False, download_grist_doc=False
            ),
            dag_status=DagStatus.RUN,
        ),
        steps=[validate_dag_parameters, copy_s3_files, del_s3_files],
    )

    del_task = dag.get_task("del_s3_files")
    copy_task = dag.get_task("copy_s3_files")

    # L'archivage (copy) précède le nettoyage (del).
    assert "copy_s3_files" in del_task.upstream_task_ids
    assert copy_task.downstream_task_ids == {"del_s3_files"}
