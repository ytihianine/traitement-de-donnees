"""Factories that build the project's Airflow DAGs from a declarative definition.

Every DAG of the project shares the same skeleton: standard `default_args`, the `params` contract checked
by `validate_dag_parameters()`, an error mail on failure, no catchup. These factories own that skeleton so
a DAG file only declares what differs: its `DagDefinition` and its steps.
"""

import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from enum import StrEnum
from functools import partial
from pathlib import Path
from typing import Any

from airflow.sdk import DAG
from airflow.sdk.bases.operator import chain
from dags.applications.dbt_build.tasks import trigger_dbt_build
from dags.applications.s3_archivage.tasks import trigger_s3_archivage

from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.domain.pipeline.model import ExecutionOptions
from modules.infra.airflow.common_tasks.grist import download_grist_doc_to_s3
from modules.infra.airflow.common_tasks.s3 import looking_for_files
from modules.infra.airflow.common_tasks.sql import (
    copy_tmp_table_to_real_table,
    create_projet_snapshot,
    create_tmp_tables,
    delete_tmp_tables,
    ensure_partition,
    refresh_views,
    update_projet_snapshot_status,
)
from modules.infra.airflow.common_tasks.validation import validate_dag_parameters
from modules.infra.airflow.dag import create_dag_params, create_default_args
from modules.infra.mails.default_smtp import MailStatus, create_send_mail_callback

# A step is called with no argument inside the DAG context and returns what `chain` links:
# an operator, an XComArg (`@task`) or a TaskGroup (`@task_group`). Pass it uncalled; use
# `functools.partial` to bind arguments. A list of tasks is a stage whose tasks run in parallel.
Task = Callable[[], Any]
Stage = Task | Sequence[Task]

GRIST_DOC_DATASET = "grist_doc"


@dataclass(frozen=True)
class DagDefinition:
    """What differs from one DAG to another. Everything else is set by the factories.

    Attributes:
        dag_id: Airflow DAG id.
        nom_projet: Project name, as registered in the configuration DB.
        schedule: Cron expression, preset, timedelta, or None for manually triggered DAGs.
        db_params: Database schemas. Required, even for DAGs that do not touch the DB.
        feature_flags: Behaviors enabled for the DAG and its tasks.
        dag_status: DagStatus.DEV skips every task that checks `should_skip_task`.
        description: Short description shown in the Airflow UI (in French).
        tags: Tags shown in the Airflow UI.
        default_args: Task default args. Defaults to `create_default_args()`.
        max_active_runs: Maximum number of concurrent runs.
        max_consecutive_failed_dag_runs: Failed runs in a row before Airflow pauses the DAG. 0 disables it.
        mail_on_success: Also send a mail when a run succeeds. A mail is always sent on failure.
    """

    dag_id: str
    nom_projet: str
    schedule: str | timedelta | None
    db_params: DBParams
    feature_flags: FeatureFlagsEnable
    dag_status: DagStatus = DagStatus.DEV
    description: str | None = None
    tags: tuple[str, ...] = ()
    default_args: Mapping[str, Any] | None = None
    max_active_runs: int = 1
    max_consecutive_failed_dag_runs: int = 1
    mail_on_success: bool = False


class EtlSource(StrEnum):
    """Where the raw data of an ETL DAG comes from."""

    GRIST = "grist"
    """Download the project's Grist document (dataset `grist_doc`) to S3."""
    S3_FILES = "s3_files"
    """Wait until every source file of the project is present in S3."""
    NONE = "none"
    """No source step: the processing steps fetch their data themselves (API, database...)."""


def create_dag(definition: DagDefinition, steps: Sequence[Stage]) -> DAG:
    """Create a DAG that runs each stage of `steps`, in order.

    The DAG runs exactly the given steps: start them with `validate_dag_parameters`.

    Args:
        definition: DAG settings.
        steps: Stages run one after the other. A stage is a step or a list of steps run in parallel.

    Returns:
        The DAG, registered in Airflow like a `@dag`-decorated one.
    """
    return _build_dag(definition=definition, stages=steps, fileloc=_caller_file())


def create_etl_dag(
    definition: DagDefinition,
    execution_options: Mapping[str, ExecutionOptions],
    processing_tasks: Sequence[Stage],
    source: EtlSource,
    dbt_project_subpath: Path | None = None,
    nom_projet_parent: str | None = None,
    refresh_materialized_views: bool = False,
    final_tasks: Sequence[Stage] = (),
    with_s3_archivage: bool = True,
) -> DAG:
    """Create a DAG running the standard ETL chain around the project's own processing steps.

    Chain: validate params -> fetch the source -> create the project snapshot -> create tmp tables
    -> `processing` -> ensure partitions -> copy tmp tables to prod -> refresh materialized views
    -> mark the snapshot as done -> trigger the dedicated dbt build DAG -> trigger the dedicated S3 archive DAG
    -> delete tmp tables -> `final_tasks`.

    The dbt build is delegated to the dedicated `dbt_build` DAG, which receives the project name, the dbt
    project sub-path and the prod schema through the run `conf` and is awaited before the run goes on. It is
    skipped when `dbt_project_subpath` is not set.

    The S3 archivage is delegated to the dedicated `s3_archivage` DAG, which archives
    (`copy_s3_files`) then cleans (`del_s3_files`) the project's S3 files in order and is
    awaited before the run ends. It is skipped when `with_s3_archivage` is not set.

    Partitions are only ensured when at least one dataset of `execution_options` is partitioned.

    Args:
        definition: DAG settings.
        execution_options: Execution options of every dataset of the DAG, keyed by dataset name.
        processing_tasks: Stages that fill the tmp tables, run in order (see `create_dag`).
        source: Where the raw data comes from.
        dbt_project_subpath: dbt project path relative to the repo root, e.g. `Path("dags/sg/dsci/demo")`,
            built in `definition.db_params.prod_schema` by the dedicated `dbt_build` DAG. No dbt build when None.
        nom_projet_parent: Project whose latest completed snapshot is the parent of this DAG's snapshot.
        refresh_materialized_views: Refresh the materialized views of the prod schema once the data is loaded.
        final_tasks: Stages run after the cleanup, e.g. to trigger the DAGs that depend on this one.
        with_s3_archivage: Trigger the dedicated S3 archive DAG (archive + cleanup) at the end of the chain.
            Set to False for a project that does not need an S3 archiving step.

    Returns:
        The DAG, registered in Airflow like a `@dag`-decorated one.
    """
    source_steps: dict[EtlSource, list[Stage]] = {
        EtlSource.GRIST: [partial(download_grist_doc_to_s3, dataset_name=GRIST_DOC_DATASET)],
        EtlSource.S3_FILES: [partial(looking_for_files, nom_projet=definition.nom_projet)],
        EtlSource.NONE: [],
    }

    stages: list[Stage] = [
        validate_dag_parameters,
        *source_steps[source],
        partial(create_projet_snapshot, nom_projet_parent=nom_projet_parent),
        partial(create_tmp_tables, execution_options=execution_options),
        *processing_tasks,
        partial(ensure_partition, execution_options=execution_options),
        partial(copy_tmp_table_to_real_table, execution_options=execution_options),
        *([refresh_views] if refresh_materialized_views else []),
        update_projet_snapshot_status,
        *(
            [
                partial(
                    trigger_dbt_build,
                    nom_projet=definition.nom_projet,
                    dbt_project_subpath=dbt_project_subpath,
                    prod_schema=definition.db_params.prod_schema,
                )
            ]
            if dbt_project_subpath
            else []
        ),
        *([partial(trigger_s3_archivage, nom_projet=definition.nom_projet)] if with_s3_archivage else []),
        delete_tmp_tables,
        *final_tasks,
    ]
    return _build_dag(definition=definition, stages=stages, fileloc=_caller_file())


def _caller_file() -> str:
    """File of the code that called the public factory, i.e. the DAG file."""
    return sys._getframe(2).f_code.co_filename


def _build_dag(definition: DagDefinition, stages: Sequence[Stage], fileloc: str) -> DAG:
    default_args = create_default_args() if definition.default_args is None else dict(definition.default_args)
    on_success_callback = (
        create_send_mail_callback(mail_status=MailStatus.SUCCESS) if definition.mail_on_success else None
    )

    with DAG(
        dag_id=definition.dag_id,
        schedule=definition.schedule,
        description=definition.description,
        tags=list(definition.tags),
        default_args=default_args,
        params=create_dag_params(
            nom_projet=definition.nom_projet,
            dag_status=definition.dag_status,
            db_params=definition.db_params,
            feature_flags=definition.feature_flags,
        ),  # type: ignore
        max_active_runs=definition.max_active_runs,
        max_consecutive_failed_dag_runs=definition.max_consecutive_failed_dag_runs,
        catchup=False,
        on_failure_callback=create_send_mail_callback(mail_status=MailStatus.ERROR),
        on_success_callback=on_success_callback,
    ) as dag:
        # DAG() records the file that instantiated it, which is this module: point Airflow (UI code view,
        # DagBag) to the DAG file instead.
        dag.fileloc = fileloc
        chain(*[_run_stage(stage) for stage in stages])

    return dag


def _run_stage(stage: Stage) -> Any:
    if callable(stage):
        return _run_task(stage)
    return [_run_task(task) for task in stage]


def _run_task(task: Task) -> Any:
    result = task()
    if result is None:
        raise TypeError(
            f"DAG task {task!r} returned None. A task must return the task(s) to chain: "
            "pass the @task / @task_group function itself, or return the last task created."
        )
    return result
