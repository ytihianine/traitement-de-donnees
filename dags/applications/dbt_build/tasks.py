"""Étapes du DAG dédié au build dbt et de son déclenchement depuis la factory ETL."""

from pathlib import Path

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from dags.applications.dbt_build.config import dag_id_dbt_build


def trigger_dbt_build(nom_projet: str, dbt_project_subpath: Path | str, prod_schema: str) -> TriggerDagRunOperator:
    """Construit l'opérateur qui déclenche le DAG dédié au build dbt.

    Le DAG dédié est partagé entre tous les projets : le projet, son projet dbt et le
    schéma cible sont transmis à l'exécution via le `conf` de l'opérateur, afin qu'un
    même DAG puisse construire les modèles d'un projet différent à chaque run.
    `wait_for_completion=True` fait attendre au run ETL la fin du build dbt avant de
    se clôturer.

    Args:
        nom_projet: Nom du projet, tel que déclaré dans `dim_projet`.
        dbt_project_subpath: Chemin du projet dbt relatif à la racine du dépôt, ex. `Path("dags/sg/dsci/demo")`.
            Transmis sous forme de chaîne : le `conf` doit être sérialisable en JSON.
        prod_schema: Schéma de production du projet, dans lequel les modèles sont construits.

    Returns:
        L'opérateur de déclenchement à enchaîner dans le DAG.
    """
    return TriggerDagRunOperator(
        task_id="trigger_dbt_build",
        trigger_dag_id=dag_id_dbt_build,
        conf={
            "nom_projet": nom_projet,
            "dbt_project_subpath": Path(dbt_project_subpath).as_posix(),
            "prod_schema": prod_schema,
        },
        wait_for_completion=True,
    )
