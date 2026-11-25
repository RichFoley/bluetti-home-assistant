"""BLE telemetry freshness: only accepted readings keep sensors available."""

from __future__ import annotations

import asyncio

import pytest
from homeassistant.core import HomeAssistant

from .helpers import SN2, advance, ble_device, track

VALID = {"PVAllTotalPower": 500, "SOC": 80}


async def test_initial_valid_reading(hass: HomeAssistant) -> None:
    device = ble_device()
    seen = track(device)
    assert not device.telemetry_available  # before the first reading
    await device.update_from_bluetooth(VALID)
    assert device.telemetry_available
    assert device.get_state("PVAllTotalPower").fn_value == "500"
    assert seen[-1] is True


async def test_startup_unavailable_even_when_connected(hass: HomeAssistant) -> None:
    device = ble_device()
    assert device.bluetooth_connected
    assert not device.telemetry_available


@pytest.mark.parametrize("failed", [None, {}, {"PVAllTotalPower": None}])
async def test_failed_or_empty_reads_do_not_refresh(hass, freezer, failed) -> None:
    """Connected client, polling keeps failing: unavailable after the timeout."""
    device = ble_device()  # default settings: 150 s
    seen = track(device)
    await device.update_from_bluetooth(VALID)
    for _ in range(14):  # a poll every 10 s, all failing
        await advance(hass, freezer, 10)
        await device.update_from_bluetooth(failed)
    assert device.telemetry_available
    assert device.bluetooth_connected
    await advance(hass, freezer, 10)  # 150 s since the last valid reading
    assert not device.telemetry_available
    assert seen[-1] is False
    # The value is kept, not replaced with 0; it is just not shown as current.
    assert device.get_state("PVAllTotalPower").fn_value == "500"


async def test_identical_and_zero_readings_stay_available(hass, freezer) -> None:
    device = ble_device()
    seen = track(device)
    for _ in range(30):  # 30 polls, 10 s apart = 300 s, twice the timeout
        await device.update_from_bluetooth({"PVAllTotalPower": 0, "SOC": 80})
        await advance(hass, freezer, 10)
    assert device.telemetry_available
    assert device.get_state("PVAllTotalPower").fn_value == "0"
    assert False not in seen


@pytest.mark.parametrize(
    ("setting", "slow_read"),
    [
        ({"ble_polling_interval": 10, "ble_polling_timeout": 120}, 125),
        ({"ble_polling_interval": 60, "ble_polling_timeout": 180}, 185),
        ({"ble_polling_interval": 5, "ble_polling_timeout": 60}, 65),
    ],
)
async def test_slow_reads_and_retries_within_budget(hass, freezer, setting, slow_read) -> None:
    """A poll that uses its whole budget (retries, handshake) is not an outage."""
    device = ble_device(ble_setting=setting)
    seen = track(device)
    await device.update_from_bluetooth(VALID)
    for _ in range(3):
        await advance(hass, freezer, setting["ble_polling_interval"] + slow_read)
        assert device.telemetry_available
        await device.update_from_bluetooth(VALID)
    assert False not in seen


async def test_long_interval_configuration_expires_later(hass, freezer) -> None:
    device = ble_device(ble_setting={"ble_polling_interval": 60, "ble_polling_timeout": 180})
    await device.update_from_bluetooth(VALID)
    await advance(hass, freezer, 259)
    assert device.telemetry_available
    await advance(hass, freezer, 1)
    assert not device.telemetry_available


async def test_hung_read_still_expires(hass, freezer) -> None:
    """A poll that never returns cannot hold the sensors available."""
    device = ble_device()
    device.local_down_path = "/dev/null"
    never = asyncio.Event()

    async def hung_read():
        await never.wait()

    device.device_reader.read_data = hung_read
    seen = track(device)
    await device.update_from_bluetooth(VALID)
    task = hass.async_create_background_task(device.read_data_from_ble(), "hung read")
    await advance(hass, freezer, 150)
    assert not task.done()
    assert not device.telemetry_available
    assert seen[-1] is False
    task.cancel()


async def test_disconnect_then_recovery(hass, freezer) -> None:
    device = ble_device()
    seen = track(device)
    await device.update_from_bluetooth(VALID)
    device.device_reader.client.is_connected = False
    await advance(hass, freezer, 60)
    # A short reconnect within the window is not an outage.
    assert device.telemetry_available
    await advance(hass, freezer, 90)
    assert not device.telemetry_available
    # Reconnected, but no reading yet: still unavailable.
    device.device_reader.client.is_connected = True
    await device.update_from_bluetooth(None)
    assert not device.telemetry_available
    await device.update_from_bluetooth({"PVAllTotalPower": 120, "SOC": 81})
    assert device.telemetry_available
    assert device.get_state("PVAllTotalPower").fn_value == "120"
    assert seen[-1] is True


async def test_devices_are_independent(hass, freezer) -> None:
    a = ble_device()
    b = ble_device(sn=SN2)
    await a.update_from_bluetooth(VALID)
    await advance(hass, freezer, 100)
    await b.update_from_bluetooth(VALID)
    await advance(hass, freezer, 60)
    assert not a.telemetry_available
    assert b.telemetry_available
