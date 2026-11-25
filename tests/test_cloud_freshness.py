"""Cloud telemetry freshness: pushes and valid status answers, nothing else."""

from __future__ import annotations

import asyncio
import json
from datetime import timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.util import dt as dt_util

from custom_components.bluetti.api.websocket import StompListener
from custom_components.bluetti.freshness import CLOUD_FRESHNESS_TIMEOUT
from custom_components.bluetti.models import BluettiData

from .helpers import (
    CREATED,
    SN,
    SN2,
    advance,
    cloud_device,
    product,
    response,
    status_response,
    track,
)

CST = timezone(timedelta(hours=8))


async def settle() -> None:
    """Let callbacks and coroutines scheduled 'threadsafe' run."""
    for _ in range(10):
        await asyncio.sleep(0)


def push(sn: str = SN, *, offset: float = 0, stamp: str | None = None,
         message_type: str = "DEVICE_REALTIME_STATUS", all_null: bool = False) -> str:
    """A websocket MESSAGE body as the cloud sends it."""
    if stamp is None:
        when = dt_util.utcnow() + timedelta(seconds=offset)
        stamp = when.astimezone(CST).strftime("%Y-%m-%d %H:%M:%S")
    return json.dumps({"data": {"message": {
        "deviceSn": sn,
        "messageType": message_type,
        "payload": {"allFieldIsNull": all_null, "timestamp": stamp, "powerPvIn": 500},
    }}})


def cloud_data(hass: HomeAssistant, *sns: str, answer=None) -> BluettiData:
    products = response(data=[product(sn, states=[]) for sn in sns or (SN,)]).data
    data = BluettiData(hass, products)
    for device in data.devices:
        device.states = cloud_device(device.sn).states
        client = MagicMock()
        client.get_device_status = AsyncMock(return_value=answer or status_response(device.sn))
        device._api_client = client
        CREATED.append(device)
    return data


async def test_initial_valid_fetch(hass: HomeAssistant) -> None:
    device = cloud_device()
    device._api_client = MagicMock(get_device_status=AsyncMock(return_value=status_response(pv="321")))
    seen = track(device)
    assert not device.telemetry_available  # cached config-entry states are not fresh
    await device._async_update()
    assert device.telemetry_available
    assert device.get_state("PVAllTotalPower").fn_value == "321"
    assert seen and all(seen)


async def test_startup_cached_online_flag_is_not_fresh(hass: HomeAssistant) -> None:
    device = cloud_device(online="1")
    assert device.online
    assert not device.telemetry_available


async def test_online_but_no_telemetry_goes_stale(hass, freezer) -> None:
    data = cloud_data(hass)
    device = data.devices[0]
    seen = track(device)
    await device._async_update()
    assert device.telemetry_available
    await advance(hass, freezer, CLOUD_FRESHNESS_TIMEOUT - 1)
    assert device.telemetry_available
    await advance(hass, freezer, 1)
    assert device.online  # the cloud still says online
    assert not device.telemetry_available
    assert seen[-1] is False  # propagated without any data callback
    assert device.get_state("PVAllTotalPower").fn_value == "500"  # not zeroed


async def test_pushes_with_identical_values_stay_available(hass, freezer) -> None:
    data = cloud_data(hass)
    device = data.devices[0]
    seen = track(device)
    for _ in range(30):  # one push a minute for 30 min
        data.web_socket_message_handler(push())
        await settle()
        await advance(hass, freezer, 60)
    assert device.telemetry_available
    assert False not in seen
    assert device._api_client.get_device_status.await_count == 30


async def test_zero_watt_readings_are_valid(hass, freezer) -> None:
    data = cloud_data(hass, answer=status_response(pv="0", soc="55"))
    device = data.devices[0]
    await device._async_update()
    assert device.telemetry_available
    assert device.get_state("PVAllTotalPower").fn_value == "0"


async def test_push_alone_refreshes_when_fetch_fails(hass, freezer) -> None:
    """A realtime push is the unit reporting: it counts even if the fetch fails."""
    data = cloud_data(hass)
    device = data.devices[0]
    await device._async_update()
    device._api_client.get_device_status.side_effect = RuntimeError("cloud down")
    for _ in range(15):
        await advance(hass, freezer, 60)
        data.web_socket_message_handler(push())
        await settle()
    assert device.telemetry_available


async def test_heartbeats_and_connected_frames_do_not_refresh(hass, freezer) -> None:
    data = cloud_data(hass)
    device = data.devices[0]
    await device._async_update()
    client = MagicMock(heartbeat_interval=60)
    listener = StompListener(client, data.web_socket_message_handler)
    ws = MagicMock()
    for _ in range(11):
        await advance(hass, freezer, 60)
        listener.on_message(ws, "\n")  # heartbeat
        listener.on_message(ws, "CONNECTED\nheart-beat:0,0\nuser-name:someone\n\n\x00")
        await settle()
    assert not device.telemetry_available
    device._api_client.get_device_status.assert_awaited_once()


@pytest.mark.parametrize(
    "message",
    [
        push(all_null=True),
        push(message_type="DEVICE_SETTING_CHANGED"),
        push(stamp="not a time"),
        json.dumps({"data": {"message": {"deviceSn": SN, "messageType": "DEVICE_REALTIME_STATUS",
                                         "payload": {"allFieldIsNull": False}}}}),
    ],
    ids=["all-null", "other-type", "bad-stamp", "no-stamp"],
)
async def test_non_realtime_pushes_do_not_count(hass, freezer, message) -> None:
    data = cloud_data(hass)
    device = data.devices[0]
    device._api_client.get_device_status.side_effect = RuntimeError("cloud down")
    data.web_socket_message_handler(message)
    await settle()
    assert not device.telemetry_available


async def test_future_stamped_push_is_ignored(hass, freezer) -> None:
    data = cloud_data(hass)
    device = data.devices[0]
    device._api_client.get_device_status.side_effect = RuntimeError("cloud down")
    data.web_socket_message_handler(push(offset=60))
    await settle()
    assert not device.telemetry_available
    data.web_socket_message_handler(push(offset=5))  # within clock skew allowance
    await settle()
    assert device.telemetry_available


async def test_delayed_push_cannot_revive_stale_telemetry(hass, freezer) -> None:
    data = cloud_data(hass)
    device = data.devices[0]
    device._api_client.get_device_status.side_effect = RuntimeError("cloud down")
    data.web_socket_message_handler(push())
    await settle()
    assert device.telemetry_available
    old_stamp = dt_util.utcnow() - timedelta(seconds=30)
    await advance(hass, freezer, CLOUD_FRESHNESS_TIMEOUT)
    assert not device.telemetry_available
    # A push taken before the last accepted one arrives late.
    data.web_socket_message_handler(
        push(stamp=old_stamp.astimezone(CST).strftime("%Y-%m-%d %H:%M:%S"))
    )
    await settle()
    assert not device.telemetry_available
    data.web_socket_message_handler(push())
    await settle()
    assert device.telemetry_available


@pytest.mark.parametrize(
    "answer",
    [
        RuntimeError("HTTP 502"),
        response(500),
        response(0),
        response(0, []),
        status_response(sn=SN2),
        status_response(online="0"),
        response(0, [product(states=[])]),
        status_response(pv="0", soc="0"),  # reconnect "empty snapshot"
    ],
    ids=["exception", "msgcode", "no-data", "empty-list", "other-sn", "offline",
         "empty-states", "empty-snapshot"],
)
async def test_failed_or_empty_answers_do_not_refresh(hass, freezer, answer) -> None:
    data = cloud_data(hass)
    device = data.devices[0]
    await device._async_update()
    assert device.telemetry_available
    client = device._api_client.get_device_status
    if isinstance(answer, Exception):
        client.side_effect = answer
    else:
        client.return_value = answer
    for _ in range(CLOUD_FRESHNESS_TIMEOUT // 60):
        await advance(hass, freezer, 60)
        try:
            await device._async_update()
        except RuntimeError:
            pass
    assert not device.telemetry_available
    # An empty snapshot is kept out of the states: no fictitious 0 W.
    assert device.get_state("PVAllTotalPower").fn_value == "500"


async def test_cloud_request_timeout(hass, freezer) -> None:
    data = cloud_data(hass)
    device = data.devices[0]
    hang = asyncio.Event()

    async def hung(*_args):
        await hang.wait()

    device._api_client.get_device_status = hung
    task = asyncio.create_task(device._async_update())
    await settle()
    await advance(hass, freezer, 31)
    await settle()
    assert task.done() and task.exception() is None
    assert not device.telemetry_available


async def test_cloud_reports_offline_immediately_unavailable(hass, freezer) -> None:
    data = cloud_data(hass)
    device = data.devices[0]
    seen = track(device)
    await device._async_update()
    device._api_client.get_device_status.return_value = status_response(online="0")
    await advance(hass, freezer, 1)
    await device._async_update()
    assert not device.telemetry_available
    assert seen[-1] is False


async def test_older_answer_arriving_late_is_ignored(hass, freezer) -> None:
    data = cloud_data(hass)
    device = data.devices[0]
    release = asyncio.Event()

    async def slow_old(*_args):
        await release.wait()
        return status_response(pv="111")

    device._api_client.get_device_status = slow_old
    old = asyncio.create_task(device._async_update())
    await settle()
    await advance(hass, freezer, 5)
    device._api_client.get_device_status = AsyncMock(return_value=status_response(pv="222"))
    await device._async_update()
    release.set()
    await old
    assert device.get_state("PVAllTotalPower").fn_value == "222"


async def test_control_ack_does_not_refresh(hass) -> None:
    device = cloud_device()
    ack = MagicMock(msgCode=0)
    device._api_client = MagicMock(control_device=AsyncMock(return_value=ack))
    await device.set_state_value("SetCtrlAc", "0")
    assert device.get_state("SetCtrlAc").fn_value == "0"
    assert not device.telemetry_available


async def test_recovery_after_outage(hass, freezer) -> None:
    data = cloud_data(hass)
    device = data.devices[0]
    seen = track(device)
    await device._async_update()
    await advance(hass, freezer, CLOUD_FRESHNESS_TIMEOUT + 300)
    assert not device.telemetry_available
    device._api_client.get_device_status.return_value = status_response(pv="42")
    data.web_socket_message_handler(push())
    await settle()
    assert device.telemetry_available
    assert device.get_state("PVAllTotalPower").fn_value == "42"
    assert seen[-1] is True


async def test_devices_are_independent(hass, freezer) -> None:
    data = cloud_data(hass, SN, SN2)
    a, b = data.devices
    for device in data.devices:
        device._api_client.get_device_status.side_effect = RuntimeError("cloud down")
    data.web_socket_message_handler(push(SN))
    await settle()
    await advance(hass, freezer, 300)
    data.web_socket_message_handler(push(SN2))
    await settle()
    await advance(hass, freezer, 400)
    assert not a.telemetry_available
    assert b.telemetry_available
    data.cancel_freshness()
    assert not a.freshness.deadline_pending and not b.freshness.deadline_pending


async def test_unbound_device_stops_its_deadline(hass, freezer) -> None:
    data = cloud_data(hass)
    device = data.devices[0]
    await device._async_update()
    assert device.freshness.deadline_pending
    unbound = response(0, [product()])
    unbound.data[0].isBindByCurUser = "0"
    device._api_client.get_device_status.return_value = unbound
    await advance(hass, freezer, 1)
    await device._async_update()
    assert not device.freshness.deadline_pending
