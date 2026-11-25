"""Telemetry freshness tracking for BLUETTI devices.

A device's transport can look healthy (BLE client connected, cloud websocket
open, cloud ``online`` flag set) while no new measurement has arrived for a
long time. Sensors that keep showing the last value as current then feed
stale numbers to automations, statistics and energy helpers.

``TelemetryFreshness`` records when the last *valid* measurement was accepted
and arms a single deadline per device. When the deadline passes without a new
valid measurement the device's telemetry is considered stale and the owner is
notified, so Home Assistant learns about the transition even when no other
callback runs. The next valid measurement makes it fresh again.

Only callers that hold a valid, accepted measurement call ``mark_valid``.
Failed or empty reads, heartbeats, reconnects and control acknowledgements
never do.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

_LOGGER = logging.getLogger(__name__)

# Cloud mode: the cloud pushes a DEVICE_REALTIME_STATUS message for a
# reporting unit roughly once a minute, and the integration fetches the
# device state when a push arrives. No REST polling is done on a timer (the
# device status API is rate limited). Ten minutes tolerates around nine
# missed pushes, websocket reconnects (back-off up to 30 s) and brief cloud
# outages, while still bounding how long a stale reading can be shown.
CLOUD_FRESHNESS_TIMEOUT = 600

# BLE mode, see ble_freshness_timeout().
BLE_FRESHNESS_MIN = 30
# BleakScanner.discover() run before the polling timeout starts
# (device_reader_v2.ENCRYPTION_SCAN_TIMEOUT).
BLE_SCAN_ALLOWANCE = 10
# Scheduling jitter, proto loading and post-read bookkeeping.
BLE_GRACE = 10

DEFAULT_BLE_POLLING_INTERVAL = 10
DEFAULT_BLE_POLLING_TIMEOUT = 120

# A push stamped further ahead of this clock than this cannot be trusted.
MAX_FUTURE_SKEW = timedelta(seconds=10)

ScheduleFn = Callable[[float, Callable[[], None]], Callable[[], None]]


def ble_freshness_timeout(ble_setting: Mapping[str, Any] | None) -> int:
    """Return the BLE freshness timeout in seconds for the given settings.

    After a successful read the coordinator waits ``ble_polling_interval``
    before polling again. A poll, including its connect retries
    (``ble_max_retries``), the encryption handshake and every read command,
    is bounded by ``ble_polling_timeout``. The encryption advertisement scan
    runs before that timeout starts. The next valid reading after a success
    is therefore due within interval + polling timeout + scan allowance; a
    small grace is added for scheduling jitter.

    With the option bounds of the config flow (interval 5-60 s, timeout
    60-180 s) the result lies between 85 and 260 s; the defaults give 150 s.
    """
    setting = ble_setting or {}
    try:
        interval = int(setting.get("ble_polling_interval", DEFAULT_BLE_POLLING_INTERVAL))
    except (TypeError, ValueError):
        interval = DEFAULT_BLE_POLLING_INTERVAL
    try:
        polling_timeout = int(setting.get("ble_polling_timeout", DEFAULT_BLE_POLLING_TIMEOUT))
    except (TypeError, ValueError):
        polling_timeout = DEFAULT_BLE_POLLING_TIMEOUT
    return max(
        BLE_FRESHNESS_MIN,
        max(interval, 0) + max(polling_timeout, 0) + BLE_SCAN_ALLOWANCE + BLE_GRACE,
    )


def _loop_schedule(delay: float, callback: Callable[[], None]) -> Callable[[], None]:
    """Schedule on the running event loop's monotonic clock."""
    return asyncio.get_running_loop().call_later(delay, callback).cancel


class TelemetryFreshness:
    """Per-device tracker of the age of the last valid measurement."""

    def __init__(
        self,
        timeout: float,
        on_change: Callable[[], None],
        schedule: ScheduleFn | None = None,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], datetime] | None = None,
    ) -> None:
        self.timeout = timeout
        self._on_change = on_change
        self._schedule = schedule or _loop_schedule
        self._clock = clock
        self._wall_clock = wall_clock or (lambda: datetime.now(UTC))
        self._fresh = False
        self._last_valid: float | None = None
        self._last_observed: datetime | None = None
        self._deadline: float | None = None
        self._cancel_deadline: Callable[[], None] | None = None

    @property
    def is_fresh(self) -> bool:
        """Whether a valid measurement arrived within the timeout."""
        return self._fresh

    @property
    def last_valid_age(self) -> float | None:
        """Seconds since the last valid measurement, None before the first."""
        if self._last_valid is None:
            return None
        return self._clock() - self._last_valid

    @property
    def deadline_pending(self) -> bool:
        """Whether an expiry deadline is currently armed."""
        return self._cancel_deadline is not None

    def is_newer(self, observed_at: datetime) -> bool:
        """Whether observed_at is newer than the last accepted measurement."""
        return self._last_observed is None or observed_at > self._last_observed

    def mark_valid(self, observed_at: datetime | None = None) -> bool:
        """Record a valid measurement; return False if it was ignored.

        observed_at is when a timestamped measurement was taken (a realtime
        push), in UTC. Such a measurement is ignored when it is not newer than
        the last accepted one, so an out-of-order push cannot revive stale
        telemetry, and it only counts for the part of the timeout it has left:
        a push that arrives late does not buy a full new window. Without
        observed_at (a BLE poll, a cloud status answer) the measurement is
        taken as current.
        """
        delay = float(self.timeout)
        if observed_at is not None:
            if not self.is_newer(observed_at):
                _LOGGER.debug(
                    "Ignoring telemetry observed at %s: not newer than %s",
                    observed_at,
                    self._last_observed,
                )
                return False
            age = max(0.0, (self._wall_clock() - observed_at).total_seconds())
            if age >= self.timeout:
                _LOGGER.debug("Ignoring telemetry observed %.0f s ago", age)
                return False
            self._last_observed = observed_at
            delay -= age

        now = self._clock()
        self._last_valid = now
        deadline = now + delay
        if self._deadline is None or deadline > self._deadline or self._cancel_deadline is None:
            self._cancel()
            self._deadline = deadline
            self._cancel_deadline = self._schedule(delay, self._expire)

        if not self._fresh:
            self._fresh = True
            self._on_change()
        return True

    def cancel(self) -> None:
        """Stop the deadline, e.g. when the integration unloads."""
        self._cancel()

    def _cancel(self) -> None:
        if self._cancel_deadline is not None:
            self._cancel_deadline()
            self._cancel_deadline = None
        self._deadline = None

    def _expire(self) -> None:
        self._cancel_deadline = None
        self._deadline = None
        if not self._fresh:
            return
        _LOGGER.debug("No valid telemetry for %s s, marking it stale", self.timeout)
        self._fresh = False
        self._on_change()
