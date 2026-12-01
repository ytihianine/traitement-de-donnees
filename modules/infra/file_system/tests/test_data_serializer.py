"""Tests for the DataSerializer interface.

Each method has an empty body: if it lost its @abstractmethod, an implementation that forgets it
would silently return None instead of failing when it is instantiated.
"""

from modules.infra.file_system.data_serializer import DataSerializer


def test_serializers_must_provide_load_and_dump() -> None:
    assert DataSerializer.__abstractmethods__ == {"load", "dump"}
