"""Tests for the DagRepository interface.

Each method has an empty body: if it lost its @abstractmethod, an implementation that forgets it
would silently return None instead of failing when it is instantiated.
"""

from modules.domain.dag.repository import DagRepository


def test_repositories_must_provide_every_context_lookup() -> None:
    assert DagRepository.__abstractmethods__ == {
        "get_project_name",
        "get_dag_status",
        "get_execution_date",
        "get_db_info",
        "get_feature_flags",
    }
