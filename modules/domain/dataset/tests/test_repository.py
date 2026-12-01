"""Tests for the DatasetContextRepository interface.

Each method has an empty body: if it lost its @abstractmethod, an implementation that forgets it
would silently return None instead of failing when it is instantiated.
"""

from modules.domain.dataset.repository import DatasetContextRepository


def test_repositories_must_provide_every_lookup() -> None:
    assert DatasetContextRepository.__abstractmethods__ == {
        "get_list",
        "get",
        "get_list_source_fichier",
        "list_source_file_location",
        "get_list_column_mapping",
    }
