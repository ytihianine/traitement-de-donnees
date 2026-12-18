from unittest import mock

from dags.applications.s3_archivage import config
from dags.applications.s3_archivage.tasks import trigger_s3_archivage


def test_trigger_s3_archivage_builds_operator_with_correct_conf_and_wait() -> None:
    with mock.patch("dags.applications.s3_archivage.tasks.TriggerDagRunOperator") as operator_cls:
        operator = trigger_s3_archivage(nom_projet="Projet de test")

    operator_cls.assert_called_once_with(
        task_id="trigger_s3_archivage",
        trigger_dag_id=config.dag_id_s3_archivage,
        conf={"nom_projet": "Projet de test"},
        wait_for_completion=True,
    )
    assert operator is operator_cls.return_value
