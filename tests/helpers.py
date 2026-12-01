"""Outils partagés par les tests transverses sur les DAGs."""

import re
from collections import defaultdict
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
DAGS_FOLDER = REPO_ROOT / "dags"

# Un DAG est déclaré soit avec le décorateur @dag, soit avec la fabrique de modules/infra/airflow/dag_factory.py.
_DAG_DECLARATION = re.compile(r"^@dag\b|\bcreate_(?:etl_)?dag\(", flags=re.MULTILINE)


def to_repo_path(path: str | Path) -> str:
    """Chemin relatif à la racine du dépôt, au format posix (ex: dags/immobilier/oad/dags.py)."""
    return Path(path).resolve().relative_to(REPO_ROOT).as_posix()


def find_dag_files() -> list[str]:
    """Liste les fichiers de dags/ qui déclarent un DAG (décorateur @dag ou create_dag / create_etl_dag)."""
    dag_files = []
    for path in sorted(DAGS_FOLDER.rglob("*.py")):
        if "__pycache__" in path.parts or "tests" in path.parts:
            continue
        if _DAG_DECLARATION.search(path.read_text(encoding="utf-8")):
            dag_files.append(to_repo_path(path))
    return dag_files


def dags_by_file(dagbag: Any) -> dict[str, list[Any]]:
    """Regroupe les DAGs chargés par le DagBag selon leur fichier de définition."""
    grouped: dict[str, list[Any]] = defaultdict(list)
    for dag in dagbag.dags.values():
        grouped[to_repo_path(dag.fileloc)].append(dag)
    return dict(grouped)


def import_errors_by_file(dagbag: Any) -> dict[str, str]:
    """Erreurs d'import du DagBag, indexées par chemin relatif à la racine du dépôt."""
    return {to_repo_path(path): str(error) for path, error in dagbag.import_errors.items()}
