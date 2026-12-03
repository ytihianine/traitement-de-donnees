"""Intégrité des DAGs : chaque fichier de DAG se charge sans erreur, sans base ni connexion.

Une erreur d'import fait disparaître le DAG de l'UI Airflow. Le parsing est répété
en continu par le DAG processor : il ne doit faire aucun accès réseau ou base de données.
"""

from typing import Any

import pytest

from tests.helpers import dags_by_file, find_dag_files, import_errors_by_file


@pytest.mark.parametrize("dag_file", find_dag_files())
def test_dag_file_loads_without_error(dagbag: Any, dag_file: str) -> None:
    import_errors = import_errors_by_file(dagbag)
    assert dag_file not in import_errors, f"Erreur d'import de {dag_file} :\n{import_errors[dag_file]}"

    assert dags_by_file(dagbag).get(dag_file), (
        f"{dag_file} déclare un DAG mais aucun DAG n'a été chargé : "
        "create_dag / create_etl_dag est-il appelé au niveau du module, "
        "ou la fonction décorée par @dag est-elle bien appelée en fin de fichier ?"
    )


def test_no_import_error_outside_dag_files(dagbag: Any) -> None:
    """Les autres fichiers de dags/ examinés par le DagBag doivent aussi s'importer sans erreur."""
    dag_files = set(find_dag_files())
    other_errors = {path: error for path, error in import_errors_by_file(dagbag).items() if path not in dag_files}
    assert not other_errors, "Erreurs d'import hors fichiers @dag :\n" + "\n\n".join(
        f"{path} :\n{error}" for path, error in other_errors.items()
    )
