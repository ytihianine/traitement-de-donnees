"""Étapes du DAG dédié d'archivage S3 et de son déclenchement depuis la factory ETL."""

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from dags.applications.s3_archivage.config import dag_id_s3_archivage


def trigger_s3_archivage(nom_projet: str) -> TriggerDagRunOperator:
    """Construit l'opérateur qui déclenche le DAG dédié d'archivage S3.

    Le DAG dédié est partagé entre tous les projets : le projet à archiver est
    transmis à l'exécution via le `conf` de l'opérateur, afin qu'un même DAG
    puisse traiter un projet différent à chaque run. `wait_for_completion=True`
    fait attendre au run ETL la fin de l'archivage/nettoyage avant de se clôturer.

    Args:
        nom_projet: Nom du projet à archiver, tel que déclaré dans `dim_projet`.

    Returns:
        L'opérateur de déclenchement à enchaîner dans le DAG.
    """
    return TriggerDagRunOperator(
        task_id="trigger_s3_archivage",
        trigger_dag_id=dag_id_s3_archivage,
        conf={"nom_projet": nom_projet},
        wait_for_completion=True,
    )
