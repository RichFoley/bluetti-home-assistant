"""Builders shared by the BLUETTI freshness tests."""

from __future__ import annotations

from datetime import timedelta
from types import SimpleNamespace

from homeassistant.core import HomeAssistant
from homeassistant.util import dt as dt_util
from pydantic import TypeAdapter
from pytest_homeassistant_custom_component.common import async_fire_time_changed

from custom_components.bluetti.api.unify_response import UnifyResponse
from custom_components.bluetti.const import ControlMode
from custom_components.bluetti.freshness import ble_freshness_timeout
from custom_components.bluetti.model.product import UserProduct
from custom_components.bluetti.models import BluettiDevice

SN = "EL300TEST0001"

# Every device built here, so a fixture can stop their freshness deadlines;
# Home Assistant's test harness fails a test that leaves timers behind.
CREATED: list[BluettiDevice] = []
SN2 = "EL300TEST0002"


def state_list(pv: str = "500", soc: str = "80") -> list[dict]:
    """A deviceStates stateList with two sensors and a switch."""
    return [
        {
            "fnCode": "PVAllTotalPower",
            "fnName": "Solar input",
            "fnValue": pv,
            "fnType": "SENSOR",
            "sensorInfo": {"sensorType": "SensorDeviceClass.POWER", "unit": "W"},
        },
        {
            "fnCode": "SOC",
            "fnName": "Battery",
            "fnValue": soc,
            "fnType": "SENSOR",
            "sensorInfo": {"sensorType": "SensorDeviceClass.BATTERY", "unit": "%"},
        },
        {"fnCode": "SetCtrlAc", "fnName": "AC", "fnValue": "1", "fnType": "SWITCH"},
    ]


def response(msg_code: int = 0, data: list[dict] | None = None) -> UnifyResponse:
    """A cloud answer, parsed the way the API client parses it."""
    body = {"msgId": "1", "msgCode": msg_code, "data": data}
    return TypeAdapter(UnifyResponse[list[UserProduct]]).validate_python(body)


def product(sn: str = SN, online: str = "1", states: list[dict] | None = None) -> dict:
    return {"sn": sn, "online": online, "stateList": states if states is not None else state_list(),
            "isBindByCurUser": "1"}


def status_response(
    sn: str = SN, online: str = "1", pv: str = "500", soc: str = "80", msg_code: int = 0
) -> UnifyResponse:
    """A cloud deviceStates answer."""
    return response(msg_code, [product(sn, online, state_list(pv, soc))])


def cloud_device(sn: str = SN, online: str = "1") -> BluettiDevice:
    device = BluettiDevice(
        device_id=sn, on_line=online, name=sn, sn=sn, model="Elite 300",
        state_list=state_list(), control_mode=ControlMode.CLOUD,
    )
    CREATED.append(device)
    return device


def ble_device(sn: str = SN, ble_setting: dict | None = None) -> BluettiDevice:
    """A BLE device with a stand-in reader whose client reports connected."""
    device = BluettiDevice(
        device_id=sn, on_line="0", name=sn, sn=sn, model="Elite 300",
        state_list=state_list(), control_mode=ControlMode.BLE,
    )
    device.device_reader = SimpleNamespace(
        oak_device=SimpleNamespace(
            proto_fn_to_oakfn=lambda code: code,
            device_proto_ver="gen1",
            proto_file_path="/dev/null",
        ),
        client=SimpleNamespace(is_connected=True),
    )
    device.freshness.timeout = ble_freshness_timeout(ble_setting)
    CREATED.append(device)
    return device


def track(device: BluettiDevice) -> list[bool]:
    """Record telemetry_available at every callback the device makes."""
    seen: list[bool] = []
    device.register_callback(lambda: seen.append(device.telemetry_available))
    return seen


async def advance(hass: HomeAssistant, freezer, seconds: float) -> None:
    """Move frozen time forward and run the timers that became due."""
    freezer.tick(timedelta(seconds=seconds))
    async_fire_time_changed(hass, dt_util.utcnow())
    await hass.async_block_till_done()
