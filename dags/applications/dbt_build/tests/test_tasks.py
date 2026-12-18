import json
from pathlib import Path
from unittest import mock

from dags.applications.dbt_build import config
from dags.applications.dbt_build.tasks import trigger_dbt_build


def test_trigger_dbt_build_builds_operator_with_correct_conf_and_wait() -> None:
    with mock.patch("dags.applications.dbt_build.tasks.TriggerDagRunOperator") as operator_cls:
        operator = trigger_dbt_build(
            nom_projet="Projet de test",
            dbt_project_subpath=Path("dags/projet_test"),
            prod_schema="schema_test",
        )

    operator_cls.assert_called_once_with(
        task_id="trigger_dbt_build",
        trigger_dag_id=config.dag_id_dbt_build,
        conf={
            "nom_projet": "Projet de test",
            "dbt_project_subpath": "dags/projet_test",
            "prod_schema": "schema_test",
        },
        wait_for_completion=True,
    )
    assert operator is operator_cls.return_value


def test_trigger_dbt_build_conf_is_json_serializable() -> None:
    operator = trigger_dbt_build(
        nom_projet="Projet de test",
        dbt_project_subpath=Path("dags/projet_test"),
        prod_schema="schema_test",
    )

    assert operator.trigger_dag_id == "dbt_build"
    assert operator.wait_for_completion is True
    assert json.loads(json.dumps(operator.conf)) == {
        "nom_projet": "Projet de test",
        "dbt_project_subpath": "dags/projet_test",
        "prod_schema": "schema_test",
    }
