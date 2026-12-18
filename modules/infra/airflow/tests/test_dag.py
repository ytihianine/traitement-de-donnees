from types import SimpleNamespace
from typing import Any

from modules.infra.airflow.dag import AirflowDagRepository


def make_context(**overrides: Any) -> dict[str, Any]:
    context = {
        "params": {"nom_projet": "Projet statique"},
    }
    context.update(overrides)
    return context


def test_get_project_name_prefers_dag_run_conf() -> None:
    repo = AirflowDagRepository()

    assert repo.get_project_name(make_context(dag_run={"conf": {"nom_projet": "Projet transmis"}})) == (
        "Projet transmis"
    )


def test_get_project_name_reads_conf_from_dag_run_object() -> None:
    repo = AirflowDagRepository()
    dag_run = SimpleNamespace(conf={"nom_projet": "Projet transmis via objet"})

    assert repo.get_project_name(make_context(dag_run=dag_run)) == "Projet transmis via objet"


def test_get_project_name_falls_back_to_static_param_without_conf() -> None:
    repo = AirflowDagRepository()

    assert repo.get_project_name(make_context(dag_run=None)) == "Projet statique"
    assert repo.get_project_name(make_context()) == "Projet statique"


def test_get_project_name_raises_when_project_is_missing() -> None:
    from modules.infra.airflow.dag import AirflowDagRepository as Repo

    repo = Repo()
    context = make_context(params={}, dag_run=None)

    try:
        repo.get_project_name(context)
    except ValueError as err:
        assert "nom_projet" in str(err)
