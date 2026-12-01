"""Tests for the OutputAdapter interface and the registry that picks an adapter for a pipeline output."""

import pytest

from modules.domain.dataset.ports import DatasetLocationProvider
from modules.domain.pipeline.output import OutputAdapter, OutputAdapterRegistry


class AdapterFor(OutputAdapter):
    """Adapter that supports the outputs of one type."""

    def __init__(self, output_type: type) -> None:
        self.output_type = output_type

    def supports(self, output: object) -> bool:
        return isinstance(output, self.output_type)

    def write(self, output: object, provider: DatasetLocationProvider, location: str) -> None:
        raise AssertionError("the registry only selects adapters")


def test_adapters_must_provide_supports_and_write() -> None:
    assert OutputAdapter.__abstractmethods__ == {"supports", "write"}


def test_registry_returns_the_adapter_that_supports_the_output() -> None:
    text_adapter, number_adapter = AdapterFor(str), AdapterFor(int)
    registry = OutputAdapterRegistry(adapters=[text_adapter, number_adapter])

    assert registry.get_adapter("a") is text_adapter
    assert registry.get_adapter(1) is number_adapter


def test_registry_prefers_the_first_adapter_that_supports_the_output() -> None:
    generic, specific = AdapterFor(object), AdapterFor(int)

    assert OutputAdapterRegistry(adapters=[specific, generic]).get_adapter(1) is specific
    assert OutputAdapterRegistry(adapters=[generic, specific]).get_adapter(1) is generic


def test_registry_rejects_an_output_no_adapter_supports() -> None:
    registry = OutputAdapterRegistry(adapters=[AdapterFor(str)])

    with pytest.raises(TypeError, match="No output adapter found for type int"):
        registry.get_adapter(1)
