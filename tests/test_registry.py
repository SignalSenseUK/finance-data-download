"""Tests for provider discovery."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime
from types import ModuleType

from finance_downloader.core.base_provider import BaseProvider
from finance_downloader.core.registry import ProviderRegistry, provider_classes
from finance_downloader.providers.us_treasury import UsTreasuryProvider


def test_provider_classes_skips_generic_aliases_and_base():
    module = ModuleType("fake_providers")
    module.Clock = Callable[[], datetime]
    module.BaseProvider = BaseProvider
    module.UsTreasuryProvider = UsTreasuryProvider
    module.not_a_class = 42

    assert provider_classes(module) == [UsTreasuryProvider]


def test_discovery_registers_all_bundled_providers():
    reg = ProviderRegistry()
    reg.discover_providers()
    names = {p["name"] for p in reg.list_providers()}
    assert {"treasury", "cftc", "fred", "eodhd"} <= names


def test_get_provider_class_returns_class_without_instantiating():
    import pytest

    reg = ProviderRegistry()
    reg.discover_providers()
    cls = reg.get_provider_class("treasury")
    assert cls is UsTreasuryProvider
    assert reg._instances == {}

    with pytest.raises(ValueError, match="Unknown provider"):
        reg.get_provider_class("nonexistent")
