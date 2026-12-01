"""Tests for the DatasetLocationProvider and DatasetLocationProviderFactory interfaces.

Each method has an empty body: if it lost its @abstractmethod, an implementation that forgets it
would silently return None instead of failing when it is instantiated.
"""

from modules.domain.dataset.ports import DatasetLocationProvider, DatasetLocationProviderFactory


def test_providers_must_provide_read_and_write() -> None:
    assert DatasetLocationProvider.__abstractmethods__ == {"read", "write"}


def test_provider_factories_must_provide_create() -> None:
    assert DatasetLocationProviderFactory.__abstractmethods__ == {"create"}
