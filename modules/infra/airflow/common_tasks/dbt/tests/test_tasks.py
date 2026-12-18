import subprocess
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest import mock

import pytest
from modules.infra.airflow.common_tasks.dbt import tasks
from modules.infra.airflow.dag import AirflowDagRepository

TASKS_MODULE = "modules.infra.airflow.common_tasks.dbt.tasks"
CONNECTION = {"host": "db-host", "schema": "db-name", "login": "db-user", "password": "db-password"}
RUN_CONF = {
    "nom_projet": "Projet transmis",
    "dbt_project_subpath": "dags/projet_test",
    "prod_schema": "schema_transmis",
}


def make_context(dag_status: str = "RUN", db_enabled: bool = True, conf: dict[str, Any] | None = None) -> dict:
    """Contexte d'un run du DAG dédié `dbt_build`, avec ses params statiques de secours."""
    return {
        "params": {
            "nom_projet": "Build dbt",
            "dag_status": dag_status,
            "db": {"prod_schema": "dbt_build", "tmp_schema": "temporaire"},
            "enable": {
                "db": db_enabled,
                "mail": False,
                "s3": False,
                "convert_files": False,
                "download_grist_doc": False,
            },
        },
        "dag_run": {"conf": conf},
    }


@pytest.fixture
def dbt_run() -> Iterator[mock.MagicMock]:
    """Neutralise la base et le sous-processus dbt ; renvoie le mock de `subprocess.run`."""
    with (
        mock.patch(f"{TASKS_MODULE}.create_db_handler") as create_db_handler,
        mock.patch(f"{TASKS_MODULE}.get_root_folder", return_value="/repo"),
        mock.patch(f"{TASKS_MODULE}.subprocess.run") as subprocess_run,
    ):
        create_db_handler.return_value.connection = CONNECTION
        subprocess_run.return_value = subprocess.CompletedProcess(args=[], returncode=0, stdout="", stderr="")
        yield subprocess_run


def build(context: dict) -> None:
    tasks.dbt_build_models.function(dag_repo=AirflowDagRepository(), **context)


def test_dbt_build_reads_project_and_schema_from_the_run_conf(dbt_run: mock.MagicMock) -> None:
    build(make_context(conf=RUN_CONF))

    dbt_run.assert_called_once()
    cmd = dbt_run.call_args.kwargs["args"]
    env = dbt_run.call_args.kwargs["env"]
    assert cmd[:2] == ["dbt", "build"]
    assert cmd[cmd.index("--project-dir") + 1] == str(Path("/repo/dags/projet_test"))
    assert cmd[cmd.index("--profiles-dir") + 1] == str(Path("/repo/modules/infra/airflow/common_tasks/dbt"))
    assert cmd[cmd.index("--target-path") + 1] == str(Path("/tmp/dags/projet_test/target"))
    assert dbt_run.call_args.kwargs["cwd"] == str(Path("/repo/dags/projet_test"))
    # Le schéma vient du `conf` du run, pas du paramètre statique `dbt_build` du DAG.
    assert env["DBT_DB_SCHEMA"] == "schema_transmis"
    assert env["DBT_DB_HOST"] == "db-host"
    assert env["DBT_DB_NAME"] == "db-name"
    assert env["DBT_DB_USER"] == "db-user"
    assert env["DBT_DB_PASSWORD"] == "db-password"


def test_dbt_build_fails_when_dbt_fails(dbt_run: mock.MagicMock) -> None:
    dbt_run.return_value = subprocess.CompletedProcess(args=["dbt"], returncode=1, stdout="", stderr="erreur")

    with pytest.raises(subprocess.CalledProcessError):
        build(make_context(conf=RUN_CONF))


@pytest.mark.parametrize("conf", [None, {}, {"nom_projet": "Projet transmis"}])
def test_dbt_build_builds_nothing_without_dbt_project_in_conf(dbt_run: mock.MagicMock, conf: dict | None) -> None:
    build(make_context(conf=conf))

    dbt_run.assert_not_called()


def test_dbt_build_requires_the_schema_when_a_dbt_project_is_given(dbt_run: mock.MagicMock) -> None:
    conf = {"nom_projet": "Projet transmis", "dbt_project_subpath": "dags/projet_test"}

    with pytest.raises(ValueError, match="prod_schema"):
        build(make_context(conf=conf))

    dbt_run.assert_not_called()


@pytest.mark.parametrize(
    ("dag_status", "db_enabled"),
    [("DEV", True), ("RUN", False), ("DEV", False)],
    ids=["dev-status", "db-flag-off", "dev-and-db-flag-off"],
)
def test_dbt_build_is_skipped_in_dev_or_without_db_flag(
    dbt_run: mock.MagicMock, dag_status: str, db_enabled: bool
) -> None:
    build(make_context(dag_status=dag_status, db_enabled=db_enabled, conf=RUN_CONF))

    dbt_run.assert_not_called()
