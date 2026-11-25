"""Shared fixtures for the BLUETTI integration tests."""

import pytest


@pytest.fixture(autouse=True)
def auto_enable_custom_integrations(enable_custom_integrations):
    """Let Home Assistant load custom_components/bluetti."""
    yield


@pytest.fixture(autouse=True)
def cancel_device_deadlines():
    """Stop the freshness deadlines of devices a test built directly."""
    from .helpers import CREATED

    yield
    for device in CREATED:
        device.freshness.cancel()
    CREATED.clear()
