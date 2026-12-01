"""Tests for the ProjetRepository interface.

Each method has an empty body: if it lost its @abstractmethod, an implementation that forgets it
would silently return None instead of failing when it is instantiated.
"""

from modules.domain.projet.repository import ProjetRepository


def test_repositories_must_provide_every_lookup_and_snapshot_operation() -> None:
    assert ProjetRepository.__abstractmethods__ == {
        "get",
        "get_list_contact",
        "get_list_documentation",
        "get_projet_location",
        "get_projet_metadata",
        "create_projet_metadata",
        "update_projet_metadata_status",
    }
