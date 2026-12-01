"""Configuration pytest des tests transverses sur les DAGs.

Les tests de ce dossier parsent les DAGs avec le DagBag d'Airflow. Pour que le résultat
soit le même en CI et sur un poste de développement, Airflow est isolé avant tout import :
- AIRFLOW_HOME pointe vers un dossier temporaire ;
- aucune connexion, variable ou configuration Airflow n'est héritée de l'environnement.

Le parsing d'un DAG ne doit jamais dépendre d'une connexion ou d'une base de données.
"""

import os
import shutil
import tempfile
from pathlib import Path
from typing import Any

import pytest

from tests.helpers import DAGS_FOLDER

_AIRFLOW_ENV_PREFIXES = ("AIRFLOW__", "AIRFLOW_CONN_", "AIRFLOW_VAR_")
_airflow_home: Path | None = None


def pytest_configure(config: pytest.Config) -> None:
    """Isole Airflow avant que les modules de test ne l'importent."""
    global _airflow_home

    for key in [key for key in os.environ if key.startswith(_AIRFLOW_ENV_PREFIXES)]:
        del os.environ[key]

    _airflow_home = Path(tempfile.mkdtemp(prefix="airflow_home_"))
    os.environ["AIRFLOW_HOME"] = str(_airflow_home)
    os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"


def pytest_unconfigure(config: pytest.Config) -> None:
    if _airflow_home is not None:
        shutil.rmtree(_airflow_home, ignore_errors=True)


def _load_dagbag() -> Any:
    from airflow.dag_processing.dagbag import DagBag

    return DagBag(dag_folder=DAGS_FOLDER)


@pytest.fixture(scope="session")
def dagbag() -> Any:
    """DagBag chargé dans les mêmes conditions que le DAG processor, sans aucune connexion."""
    return _load_dagbag()


@pytest.fixture(scope="session")
def dagbag_without_db() -> Any:
    """DagBag chargé en neutralisant la requête Postgres faite au parsing par certains DAGs.

    Certains DAGs appellent `DEFAULT_DATASET_CONTEXT_REPO.get_list_source_fichier()` au parsing.
    Ce défaut est couvert par test_dag_integrity.py. Ici, on le neutralise pour pouvoir vérifier
    le contrat des pipelines sur tous les DAGs.
    """
    from modules.containers import DEFAULT_DATASET_CONTEXT_REPO

    # Le repository est une dataclass figée : on patche la méthode sur sa classe.
    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setattr(type(DEFAULT_DATASET_CONTEXT_REPO), "get_list_source_fichier", lambda _self, **_: [])
        dagbag = _load_dagbag()
    return dagbag
