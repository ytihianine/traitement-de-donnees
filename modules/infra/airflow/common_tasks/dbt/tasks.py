import logging
import os
import subprocess
from pathlib import Path

from airflow.sdk import task
from modules.constants import DEFAULT_PG_DATA_CONN_ID, get_root_folder
from modules.containers import DEFAULT_DAG_REPO
from modules.domain.dag.model import FeatureFlags
from modules.domain.dag.repository import DagRepository
from modules.infra.airflow.dag import get_dag_run_conf, should_skip_task
from modules.infra.database.factory import DatabaseType, DbConfig, create_db_handler


def run_dbt_build(
    profile_dir: Path,
    project_dir: Path,
    tmp_dir: Path,
    db_host: str,
    db_name: str,
    db_schema: str,
    db_user: str,
    db_password: str,
) -> None:
    _env = os.environ.copy()
    _env.update(
        {
            "DBT_DB_HOST": db_host,
            "DBT_DB_NAME": db_name,
            "DBT_DB_SCHEMA": db_schema,
            "DBT_DB_USER": db_user,
            "DBT_DB_PASSWORD": db_password,
        }
    )
    logs_dir_path = tmp_dir / "logs"
    target_path = tmp_dir / "target"

    cmd = [
        "dbt",
        "build",
        "--profiles-dir",
        str(profile_dir),
        "--project-dir",
        str(project_dir),
        "--log-path",
        str(logs_dir_path),
        "--target-path",
        str(target_path),
        "--debug",
    ]

    logging.info(msg=f"Executing dbt command: {cmd}")
    logging.info(msg=f"dbt project directory: {project_dir}")
    logging.info(msg=f"dbt profiles directory: {profile_dir}")

    result = subprocess.run(
        args=cmd,
        check=False,
        env=_env,
        text=True,
        cwd=str(project_dir),
    )
    if result.stdout:
        logging.info(msg=result.stdout)
    if result.stderr:
        logging.error(msg=result.stderr)
    if result.returncode != 0:
        raise subprocess.CalledProcessError(
            returncode=result.returncode,
            cmd=result.args,
            output=result.stdout,
            stderr=result.stderr,
        )


@task(task_id="build_dimension_models")
def dbt_build_models(
    pg_conn_id: str = DEFAULT_PG_DATA_CONN_ID,
    dag_repo: DagRepository = DEFAULT_DAG_REPO,
    **context,
) -> None:
    """
    Build the dbt models of the project carried by the run `conf`.

    The task runs in the shared `dbt_build` DAG, which the ETL factory triggers with
    `conf={"nom_projet": ..., "dbt_project_subpath": ..., "prod_schema": ...}`. The dbt project and
    the target schema therefore come from the run `conf`, not from the static DAG params.
    A run without `dbt_project_subpath` in its `conf` (e.g. a manual trigger) builds nothing.

    Args:
        pg_conn_id (str): The Postgres connection ID.
        dag_repo (DagRepository): The DAG repository instance.
        **context: Additional context passed by Airflow.

    Raises:
        ValueError: The `conf` gives a dbt project but no target schema.
    """
    if should_skip_task(context=context, feature_flag=FeatureFlags.DB):
        return

    nom_projet = dag_repo.get_project_name(context=context)
    conf = get_dag_run_conf(context=context)
    dbt_project_subpath = conf.get("dbt_project_subpath")
    if not dbt_project_subpath:
        logging.info(msg=f"No dbt_project_subpath in the run conf of project {nom_projet!r} -> nothing to build")
        return

    prod_schema = conf.get("prod_schema")
    if not prod_schema:
        raise ValueError(f"prod_schema must be defined in the run conf to build {dbt_project_subpath}")

    project_dir_subpath = Path(dbt_project_subpath)
    logging.info(msg=f"Building dbt project {project_dir_subpath} of {nom_projet!r} in schema {prod_schema!r}")

    connection = create_db_handler(
        db_type=DatabaseType.POSTGRES,
        db_config=DbConfig(connection_id=pg_conn_id),
    ).connection
    required_connection_values = {
        "host": connection.get("host"),
        "dbname": connection.get("schema"),
        "user": connection.get("login"),
    }
    missing_connection_values = [key for key, value in required_connection_values.items() if not value]
    if missing_connection_values:
        raise ValueError(f"Missing database connection values required by dbt: {', '.join(missing_connection_values)}")

    repo_dir = Path(get_root_folder())
    profile_dir = Path(get_root_folder()) / "modules" / "infra" / "airflow" / "common_tasks" / "dbt"
    tmp_dir = Path("/tmp") / project_dir_subpath

    # create_dbt_logs(logs_path=logs_path)
    run_dbt_build(
        profile_dir=profile_dir,
        project_dir=repo_dir / project_dir_subpath,
        tmp_dir=tmp_dir,
        db_host=str(required_connection_values["host"]),
        db_name=str(required_connection_values["dbname"]),
        db_schema=prod_schema,
        db_user=str(required_connection_values["user"]),
        db_password=str(connection.get("password") or ""),
    )
    # read_dbt_logs(logs_path=logs_path)
    # delete_dbt_logs(logs_path=logs_path)
