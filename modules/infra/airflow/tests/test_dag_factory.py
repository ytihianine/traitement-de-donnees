from functools import partial
from pathlib import Path
from typing import Any

import pytest
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, task
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.domain.pipeline.model import ExecutionOptions
from modules.infra.airflow.dag import create_dag_params, create_default_args
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_dag, create_etl_dag

FLAGS = FeatureFlagsEnable(db=True, mail=True, s3=True, convert_files=False, download_grist_doc=True)
PARTITIONED = {"table": ExecutionOptions(is_partitioned=True)}
NOT_PARTITIONED = {"table": ExecutionOptions(is_partitioned=False)}


def make_definition(**overrides: Any) -> DagDefinition:
    values: dict[str, Any] = {
        "dag_id": "test_dag",
        "nom_projet": "Projet test",
        "schedule": None,
        "db_params": DBParams(prod_schema="test"),
        "feature_flags": FLAGS,
    }
    values.update(overrides)
    return DagDefinition(**values)


@task
def extract() -> None:
    pass


@task
def transform_a() -> None:
    pass


@task
def transform_b() -> None:
    pass


@task
def load(target: str) -> None:
    pass


def upstream(dag: DAG, task_id: str) -> set[str]:
    return set(dag.get_task(task_id).upstream_task_ids)


def linear_task_order(dag: DAG) -> list[str]:
    """Task ids from the first task to the last one, for a DAG whose tasks form a single line."""
    order = []
    current = dag.get_task("validate_dag_params")
    while current is not None:
        order.append(current.task_id)
        downstream = list(current.downstream_list)
        assert len(downstream) <= 1, f"{current.task_id} fans out to {downstream}"
        current = downstream[0] if downstream else None
    assert len(order) == len(dag.tasks), "Some tasks are not on the main line"
    return order


# ------------------------------------------------------------------
# DagDefinition / create_dag
# ------------------------------------------------------------------


def test_dags_start_in_dev_unless_told_to_run() -> None:
    assert make_definition().dag_status == DagStatus.DEV


def test_create_dag_runs_exactly_the_given_steps_in_order() -> None:
    dag = create_dag(
        definition=make_definition(),
        steps=[extract, [transform_a, transform_b], partial(load, target="prod")],
    )

    assert set(dag.task_ids) == {"extract", "transform_a", "transform_b", "load"}
    assert upstream(dag, "extract") == set()
    assert upstream(dag, "transform_a") == {"extract"}
    assert upstream(dag, "transform_b") == {"extract"}
    assert upstream(dag, "load") == {"transform_a", "transform_b"}
    assert dag.get_task("load").op_kwargs == {"target": "prod"}  # type: ignore


def test_dag_settings_come_from_the_definition_and_project_defaults() -> None:
    dag = create_dag(
        definition=make_definition(
            schedule="0 8 * * 1-5",
            dag_status=DagStatus.RUN,
            description="Description du DAG",
            tags=("SG", "DSCI"),
            max_consecutive_failed_dag_runs=2,
        ),
        steps=[extract],
    )

    assert dag.dag_id == "test_dag"
    assert dag.description == "Description du DAG"
    assert dag.tags == {"SG", "DSCI"}
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    assert dag.max_consecutive_failed_dag_runs == 2
    assert dag.default_args == create_default_args()
    assert dag.params.dump() == create_dag_params(
        nom_projet="Projet test",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="test"),
        feature_flags=FLAGS,
    )


def test_a_mail_is_sent_on_failure_and_only_on_request_on_success() -> None:
    default_dag = create_dag(definition=make_definition(), steps=[extract])
    success_mail_dag = create_dag(definition=make_definition(mail_on_success=True), steps=[extract])

    assert default_dag.on_failure_callback
    assert not default_dag.on_success_callback
    assert success_mail_dag.on_failure_callback
    assert success_mail_dag.on_success_callback


def test_default_args_can_be_overridden() -> None:
    default_args = create_default_args(retries=3)

    dag = create_dag(definition=make_definition(default_args=default_args), steps=[extract])

    assert dag.default_args == default_args
    assert dag.get_task("extract").retries == 3


def test_dag_is_attributed_to_the_file_that_declares_it() -> None:
    dag = create_dag(definition=make_definition(), steps=[extract])

    assert Path(dag.fileloc) == Path(__file__)


def test_a_step_that_returns_nothing_is_rejected() -> None:
    def step_without_task() -> None:
        extract()

    with pytest.raises(TypeError, match="returned None"):
        create_dag(definition=make_definition(), steps=[step_without_task])


# ------------------------------------------------------------------
# create_etl_dag
# ------------------------------------------------------------------


def test_grist_etl_chain_with_every_option() -> None:
    dag = create_etl_dag(
        definition=make_definition(),
        execution_options=PARTITIONED,
        processing_tasks=[transform_a],
        source=EtlSource.GRIST,
        dbt_project_subpath=Path("dags/projet_test"),
        nom_projet_parent="Projet parent",
        refresh_materialized_views=True,
        final_tasks=[partial(EmptyOperator, task_id="end_task")],  # type: ignore
    )

    assert linear_task_order(dag) == [
        "validate_dag_params",
        "download_grist_doc_to_s3",
        "create_projet_snapshot",
        "create_tmp_tables",
        "transform_a",
        "ensure_partition",
        "copy_tmp_table_to_real_table",
        "refresh_views",
        "update_projet_snapshot_status",
        "trigger_dbt_build",
        "trigger_s3_archivage",
        "delete_tmp_tables",
        "end_task",
    ]
    assert dag.get_task("download_grist_doc_to_s3").op_kwargs == {"dataset_name": "grist_doc"}  # type: ignore
    assert dag.get_task("create_projet_snapshot").op_kwargs == {"nom_projet_parent": "Projet parent"}  # type: ignore
    dbt_trigger_task = dag.get_task("trigger_dbt_build")
    assert dbt_trigger_task.trigger_dag_id == "dbt_build"  # type: ignore[attr-defined]
    assert dbt_trigger_task.conf == {  # type: ignore[attr-defined]
        "nom_projet": "Projet test",
        "dbt_project_subpath": "dags/projet_test",
        "prod_schema": "test",
    }
    assert dbt_trigger_task.wait_for_completion is True  # type: ignore[attr-defined]
    trigger_task = dag.get_task("trigger_s3_archivage")
    assert trigger_task.trigger_dag_id == "s3_archivage"  # type: ignore[attr-defined]
    assert trigger_task.conf == {"nom_projet": "Projet test"}  # type: ignore[attr-defined]
    assert trigger_task.wait_for_completion is True  # type: ignore[attr-defined]
    assert Path(dag.fileloc) == Path(__file__)


def test_s3_files_etl_chain_waits_for_the_project_files() -> None:
    dag = create_etl_dag(
        definition=make_definition(),
        execution_options=PARTITIONED,
        processing_tasks=[transform_a, transform_b],
        source=EtlSource.S3_FILES,
    )

    assert linear_task_order(dag)[:6] == [
        "validate_dag_params",
        "looking_for_files",
        "create_projet_snapshot",
        "create_tmp_tables",
        "transform_a",
        "transform_b",
    ]
    assert dag.get_task("looking_for_files").op_kwargs == {"nom_projet": "Projet test"}  # type: ignore


def test_etl_chain_without_source_step_or_optional_steps() -> None:
    dag = create_etl_dag(
        definition=make_definition(),
        execution_options=NOT_PARTITIONED,
        processing_tasks=[transform_a],
        source=EtlSource.NONE,
    )

    assert linear_task_order(dag) == [
        "validate_dag_params",
        "create_projet_snapshot",
        "create_tmp_tables",
        "transform_a",
        "ensure_partition",
        "copy_tmp_table_to_real_table",
        "update_projet_snapshot_status",
        "trigger_s3_archivage",
        "delete_tmp_tables",
    ]


def test_dbt_build_is_delegated_to_the_dedicated_dag_only_with_a_dbt_project() -> None:
    with_dbt = create_etl_dag(
        definition=make_definition(db_params=DBParams(prod_schema="schema_projet")),
        execution_options=NOT_PARTITIONED,
        processing_tasks=[transform_a],
        source=EtlSource.NONE,
        dbt_project_subpath=Path("dags/projet_test"),
        with_s3_archivage=False,
    )
    without_dbt = create_etl_dag(
        definition=make_definition(),
        execution_options=NOT_PARTITIONED,
        processing_tasks=[transform_a],
        source=EtlSource.NONE,
        with_s3_archivage=False,
    )

    # dbt is no longer built inline: the ETL run triggers the shared dbt DAG once the snapshot is done.
    with_order = linear_task_order(with_dbt)
    assert "build_dimension_models" not in with_order
    assert with_order[-3:] == ["update_projet_snapshot_status", "trigger_dbt_build", "delete_tmp_tables"]
    assert with_dbt.get_task("trigger_dbt_build").conf == {  # type: ignore[attr-defined]
        "nom_projet": "Projet test",
        "dbt_project_subpath": "dags/projet_test",
        "prod_schema": "schema_projet",
    }

    without_order = linear_task_order(without_dbt)
    assert "trigger_dbt_build" not in without_order
    assert "build_dimension_models" not in without_order


def test_s3_archivage_trigger_is_optional() -> None:
    with_archivage = create_etl_dag(
        definition=make_definition(),
        execution_options=NOT_PARTITIONED,
        processing_tasks=[transform_a],
        source=EtlSource.NONE,
        with_s3_archivage=True,
    )
    without_archivage = create_etl_dag(
        definition=make_definition(),
        execution_options=NOT_PARTITIONED,
        processing_tasks=[transform_a],
        source=EtlSource.NONE,
        with_s3_archivage=False,
    )

    with_order = linear_task_order(with_archivage)
    without_order = linear_task_order(without_archivage)

    assert "trigger_s3_archivage" in with_order
    assert "copy_s3_files" not in with_order
    assert "del_s3_files" not in with_order
    assert with_order != without_order
    assert "trigger_s3_archivage" not in without_order
    assert "copy_s3_files" not in without_order
    assert "del_s3_files" not in without_order
