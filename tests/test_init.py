"""End to end: config entry setup, sensor states, reload and unload."""

from __future__ import annotations

import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from homeassistant.config_entries import ConfigEntryState
from homeassistant.const import STATE_UNAVAILABLE
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    get_scheduled_timer_handles,
)

from custom_components.bluetti.const import DOMAIN
from custom_components.bluetti.freshness import CLOUD_FRESHNESS_TIMEOUT

from .helpers import SN, SN2, advance, state_list, status_response
from .test_cloud_freshness import push, settle


def _entry() -> MockConfigEntry:
    products = [
        {"sn": sn, "online": "1", "model": "Elite 300", "name": sn,
         "stateList": state_list(), "control_mode": "cloud"}
        for sn in (SN, SN2)
    ]
    return MockConfigEntry(
        domain=DOMAIN,
        data={
            "auth_implementation": DOMAIN,
            "token": {"access_token": "token", "refresh_token": "refresh",
                      "expires_at": time.time() + 86400 * 30, "token_type": "Bearer"},
            "products": products,
        },
        options={"devices": [SN, SN2]},
    )


@pytest.fixture
def cloud():
    """Patch the cloud: OAuth, websocket and REST client."""
    status = {SN: status_response(SN), SN2: status_response(SN2)}

    async def get_device_status(sn):
        answer = status[sn]
        if isinstance(answer, Exception):
            raise answer
        return answer

    client = MagicMock()
    client.get_device_status = AsyncMock(side_effect=get_device_status)
    with (
        patch(
            "custom_components.bluetti.config_entry_oauth2_flow."
            "async_get_config_entry_implementation",
            AsyncMock(return_value=MagicMock()),
        ),
        patch("custom_components.bluetti.AuthTokenRefresh") as refresh,
        patch("custom_components.bluetti.StompClient") as stomp,
        patch("custom_components.bluetti.ProductClient", return_value=client),
        patch(
            "custom_components.bluetti.profile.application_profile.BleLibLoader."
            "download_dependency_libs"
        ),
    ):
        refresh.return_value.start_token_check = MagicMock()
        yield status, stomp


def _sensor(hass: HomeAssistant, sn: str) -> str:
    entity_id = er.async_get(hass).async_get_entity_id("sensor", DOMAIN, f"{sn}_PVAllTotalPower")
    assert entity_id
    return entity_id


def _freshness_timers(hass: HomeAssistant) -> list:
    return [
        h for h in get_scheduled_timer_handles(hass.loop)
        if not h.cancelled() and "TelemetryFreshness._expire" in repr(h)
    ]


async def _setup(hass: HomeAssistant, entry: MockConfigEntry) -> None:
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    await settle()


def _ws_handler(hass: HomeAssistant, entry: MockConfigEntry):
    return hass.data[DOMAIN][entry.entry_id]["bluettiDevices"].web_socket_message_handler


async def test_sensors_follow_freshness(hass, freezer, cloud) -> None:
    status, _ = cloud
    entry = _entry()
    await _setup(hass, entry)
    pv = _sensor(hass, SN)
    assert hass.states.get(pv).state == "500"

    # The cloud still answers "online", but no telemetry arrives.
    await advance(hass, freezer, CLOUD_FRESHNESS_TIMEOUT)
    assert hass.states.get(pv).state == STATE_UNAVAILABLE

    # A realtime push brings it back, with the new reading.
    status[SN] = status_response(SN, pv="0")
    _ws_handler(hass, entry)(push(SN))
    await settle()
    await hass.async_block_till_done()
    assert hass.states.get(pv).state == "0"

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_devices_are_independent(hass, freezer, cloud) -> None:
    status, _ = cloud
    entry = _entry()
    await _setup(hass, entry)
    status[SN] = RuntimeError("cloud down")
    await advance(hass, freezer, 300)
    _ws_handler(hass, entry)(push(SN2))
    _ws_handler(hass, entry)(push(SN, offset=-400))  # taken 400 s ago: 200 s left
    await settle()
    await advance(hass, freezer, 300)
    assert hass.states.get(_sensor(hass, SN)).state == STATE_UNAVAILABLE
    assert hass.states.get(_sensor(hass, SN2)).state == "500"
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_startup_without_valid_telemetry_is_unavailable(hass, freezer, cloud) -> None:
    status, _ = cloud
    status[SN] = status_response(SN, online="0")
    status[SN2] = RuntimeError("cloud down")
    entry = _entry()
    await _setup(hass, entry)
    # The config entry's cached stateList says 500 W and online; not shown.
    assert hass.states.get(_sensor(hass, SN)).state == STATE_UNAVAILABLE
    assert hass.states.get(_sensor(hass, SN2)).state == STATE_UNAVAILABLE
    assert _freshness_timers(hass) == []
    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()


async def test_reload_resets_and_unload_cleans_up(hass, freezer, cloud) -> None:
    status, stomp = cloud
    entry = _entry()
    await _setup(hass, entry)
    assert hass.states.get(_sensor(hass, SN)).state == "500"
    assert len(_freshness_timers(hass)) == 2

    # After a reload nothing carries over: without a valid answer the
    # sensors start unavailable again.
    status[SN] = RuntimeError("cloud down")
    status[SN2] = RuntimeError("cloud down")
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    await settle()
    assert entry.state is ConfigEntryState.LOADED
    assert hass.states.get(_sensor(hass, SN)).state == STATE_UNAVAILABLE
    assert _freshness_timers(hass) == []

    status[SN] = status_response(SN)
    _ws_handler(hass, entry)(push(SN))
    await settle()
    await hass.async_block_till_done()
    assert hass.states.get(_sensor(hass, SN)).state == "500"
    assert len(_freshness_timers(hass)) == 1

    assert await hass.config_entries.async_unload(entry.entry_id)
    await hass.async_block_till_done()
    assert entry.state is ConfigEntryState.NOT_LOADED
    assert _freshness_timers(hass) == []
    assert stomp.return_value.disconnect.called
