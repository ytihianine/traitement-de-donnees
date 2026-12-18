import logging
from collections.abc import Mapping
from dataclasses import asdict
from datetime import datetime, timedelta
from typing import Any

import pendulum
import pytz

from modules.constants import (
    DEFAULT_TASK_OWNER,
    FF_CONVERT_DISABLED_MSG,
    FF_DB_DISABLED_MSG,
    FF_DOWNLOAD_GRIST_DOC_DISABLED_MSG,
    FF_MAIL_DISABLED_MSG,
    FF_S3_DISABLED_MSG,
)
from modules.domain.dag.model import (
    DagConfig,
    DagStatus,
    DBParams,
    FeatureFlags,
    FeatureFlagsEnable,
)
from modules.domain.dag.repository import DagRepository

_FF_DISABLED_MESSAGES: dict[FeatureFlags, str] = {
    FeatureFlags.DB: FF_DB_DISABLED_MSG,
    FeatureFlags.S3: FF_S3_DISABLED_MSG,
    FeatureFlags.MAIL: FF_MAIL_DISABLED_MSG,
    FeatureFlags.CONVERT_FILES: FF_CONVERT_DISABLED_MSG,
    FeatureFlags.DOWNLOAD_GRIST_DOC: FF_DOWNLOAD_GRIST_DOC_DISABLED_MSG,
}


def get_dag_run_conf(context: Mapping[str, Any]) -> Mapping[str, Any]:
    """Return the `conf` of the current run, or an empty mapping when the run has none.

    The shared DAGs (`s3_archivage`, `dbt_build`) are parameterized at runtime through the `conf`
    passed by the `TriggerDagRunOperator` of the ETL factory. `context["dag_run"]` is a mapping in
    tests and a DagRun object at runtime: both are supported.
    """
    dag_run = context.get("dag_run")
    conf = dag_run.get("conf") if isinstance(dag_run, Mapping) else getattr(dag_run, "conf", None)
    return conf if isinstance(conf, Mapping) else {}


class AirflowDagRepository(DagRepository):
    def get_project_name(self, context: Mapping[str, Any]) -> str:
        """Extract project name from context, preferring the run `conf`.

        The dedicated S3 archive DAG is shared between projects and parameterized at
        runtime: it is triggered with `conf={"nom_projet": <projet>}`. Airflow does not
        copy the run `conf` into `context["params"]`, so the `conf` value is read here
        first and the static DAG param only serves as a fallback.
        """
        conf_nom_projet = get_dag_run_conf(context=context).get("nom_projet")
        if conf_nom_projet:
            return conf_nom_projet

        nom_projet = context.get("params", {}).get("nom_projet")
        if not nom_projet:
            raise ValueError("nom_projet must be defined in DAG parameters")
        return nom_projet

    def get_dag_status(self, context: Mapping[str, Any]) -> DagStatus:
        """Extract DAG status from context."""
        dag_status = context.get("params", {}).get("dag_status")
        if not dag_status:
            raise ValueError("dag_status must be defined in DAG parameters")
        return DagStatus(value=dag_status)

    def get_execution_date(
        self, context: Mapping[str, Any], use_tz: bool = False, tz_zone: str = "Europe/Paris"
    ) -> datetime:
        """Extract execution date from context."""
        execution_date = context.get("data_interval_start")

        if not execution_date or not isinstance(execution_date, datetime):
            raise ValueError("Invalid execution date in Airflow context")

        if use_tz:
            try:
                tz = pytz.timezone(zone=tz_zone)
                execution_date = execution_date.astimezone(tz=tz)
            except pytz.UnknownTimeZoneError as err:
                raise ValueError(f"Invalid timezone: {tz_zone}. Must be a valid IANA timezone.") from err

        return execution_date

    def get_db_info(self, context: Mapping[str, Any]) -> DBParams:
        """Extract database info from context."""
        db_params = context.get("params", {}).get("db", {})
        prod_schema = db_params.get("prod_schema")
        tmp_schema = db_params.get("tmp_schema")

        if not prod_schema:
            raise ValueError("prod_schema must be defined in DAG parameters under db")
        if not tmp_schema:
            raise ValueError("tmp_schema must be defined in DAG parameters under db")

        return DBParams(prod_schema=prod_schema, tmp_schema=tmp_schema)

    def get_feature_flags(self, context: Mapping[str, Any]) -> FeatureFlagsEnable:
        """Extract feature flags from context."""
        feature_flags = context.get("params", {}).get("enable", {})
        return FeatureFlagsEnable(
            db=feature_flags.get("db", False),
            mail=feature_flags.get("mail", False),
            s3=feature_flags.get("s3", False),
            convert_files=feature_flags.get("convert_files", False),
            download_grist_doc=feature_flags.get("download_grist_doc", False),
        )


def should_skip_task(
    context: Mapping[str, Any],
    feature_flag: FeatureFlags | None = None,
) -> bool:
    """Check if a task should be skipped based on DAG status and feature flags.

    Args:
        context: Airflow context
        feature_flag: Feature flag to check (e.g., FeatureFlags.DB, FeatureFlags.S3).

    Returns:
        True if the task should be skipped, False otherwise.
    """
    dag_repository = AirflowDagRepository()
    dag_status = dag_repository.get_dag_status(context=context)
    if dag_status == DagStatus.DEV:
        logging.info(msg="Dag status parameter is set to DEV -> skipping this task ...")
        return True

    if feature_flag is not None:
        flags = dag_repository.get_feature_flags(context=context)
        flag_value = getattr(flags, feature_flag.value)
        if not flag_value:
            msg = _FF_DISABLED_MESSAGES.get(feature_flag, f"{feature_flag} is disabled")
            logging.info(msg=msg)
            return True

    return False


def create_default_args(
    start_date: pendulum.DateTime | None = None,
    retries: int = 0,
    retry_delay: timedelta | None = None,
    **kwargs,
) -> dict:
    """Create standard default_args for dags."""
    args = {
        "owner": DEFAULT_TASK_OWNER,
        "depends_on_past": False,
        "start_date": start_date or pendulum.datetime(year=2026, month=1, day=1, tz="UTC"),
        "email_on_failure": False,
        "email_on_retry": False,
        "retries": retries,
    }
    if retry_delay:
        args["retry_delay"] = retry_delay
    args.update(kwargs)
    return args


def create_dag_params(
    nom_projet: str,
    dag_status: DagStatus,
    db_params: DBParams | None,
    feature_flags: FeatureFlagsEnable,
) -> dict:
    """Create standard params for dags."""
    # Using DagConfig for type checking
    dag_params = DagConfig(
        nom_projet=nom_projet,
        dag_status=dag_status,
        db=db_params,
        enable=feature_flags,
    )

    return asdict(obj=dag_params)
