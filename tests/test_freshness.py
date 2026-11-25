"""Unit tests for TelemetryFreshness with a controllable clock and scheduler."""

from datetime import UTC, datetime, timedelta

import pytest

from custom_components.bluetti.freshness import (
    CLOUD_FRESHNESS_TIMEOUT,
    TelemetryFreshness,
    ble_freshness_timeout,
)

EPOCH = datetime(2026, 11, 25, tzinfo=UTC)


class FakeTimers:
    """A deterministic clock and scheduler: no real time passes."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.timers: list[list] = []  # [when, callback, cancelled]

    def clock(self) -> float:
        return self.now

    def wall(self) -> datetime:
        return EPOCH + timedelta(seconds=self.now)

    def schedule(self, delay, callback):
        timer = [self.now + delay, callback, False]
        self.timers.append(timer)

        def cancel() -> None:
            timer[2] = True

        return cancel

    @property
    def pending(self) -> int:
        return sum(1 for t in self.timers if not t[2])

    def advance(self, seconds: float) -> None:
        self.now += seconds
        for timer in list(self.timers):
            if not timer[2] and timer[0] <= self.now:
                timer[2] = True
                timer[1]()


@pytest.fixture
def timers() -> FakeTimers:
    return FakeTimers()


def make(timers: FakeTimers, timeout: float = 150):
    changes: list[bool] = []
    fresh = TelemetryFreshness(
        timeout, lambda: changes.append(fresh.is_fresh), timers.schedule, timers.clock, timers.wall
    )
    return fresh, changes


def test_starts_stale_before_first_reading(timers):
    fresh, changes = make(timers)
    assert not fresh.is_fresh
    assert fresh.last_valid_age is None
    assert timers.pending == 0
    assert changes == []


def test_first_valid_reading_makes_fresh(timers):
    fresh, changes = make(timers)
    assert fresh.mark_valid()
    assert fresh.is_fresh
    assert changes == [True]
    assert timers.pending == 1


def test_identical_readings_keep_refreshing(timers):
    """Freshness is about arrival, not change: identical values refresh it."""
    fresh, changes = make(timers, timeout=150)
    for _ in range(10):
        fresh.mark_valid()
        timers.advance(100)
    assert fresh.is_fresh
    assert changes == [True]
    assert timers.pending == 1  # each refresh replaces the deadline


def test_outage_within_tolerance_stays_fresh(timers):
    fresh, _ = make(timers, timeout=150)
    fresh.mark_valid()
    timers.advance(149)
    assert fresh.is_fresh
    fresh.mark_valid()
    timers.advance(149)
    assert fresh.is_fresh


def test_extended_outage_expires_and_notifies_without_data(timers):
    fresh, changes = make(timers, timeout=150)
    fresh.mark_valid()
    timers.advance(150)
    assert not fresh.is_fresh
    # The transition is announced by the deadline itself.
    assert changes == [True, False]
    assert timers.pending == 0
    assert fresh.last_valid_age == 150


def test_recovery_after_expiry(timers):
    fresh, changes = make(timers, timeout=150)
    fresh.mark_valid()
    timers.advance(1000)
    assert fresh.mark_valid()
    assert fresh.is_fresh
    assert changes == [True, False, True]


def test_out_of_order_observation_is_ignored(timers):
    fresh, changes = make(timers, timeout=150)
    t0 = timers.wall()
    assert fresh.mark_valid(t0)
    timers.advance(100)
    # A delayed message observed before (or at) the last accepted one
    # does not count.
    assert not fresh.mark_valid(t0 - timedelta(seconds=30))
    assert not fresh.mark_valid(t0)
    timers.advance(50)
    assert not fresh.is_fresh
    assert changes == [True, False]
    assert fresh.mark_valid(timers.wall())
    assert fresh.is_fresh


def test_late_observation_only_counts_for_its_remaining_time(timers):
    fresh, changes = make(timers, timeout=150)
    assert fresh.mark_valid(timers.wall() - timedelta(seconds=100))
    timers.advance(49)
    assert fresh.is_fresh
    timers.advance(1)
    assert not fresh.is_fresh
    # Older than the whole timeout: it says nothing about now.
    assert not fresh.mark_valid(timers.wall() - timedelta(seconds=150))
    assert changes == [True, False]


def test_late_observation_does_not_shorten_a_later_deadline(timers):
    fresh, _ = make(timers, timeout=150)
    fresh.mark_valid()  # e.g. a cloud status answer: due at +150
    fresh.mark_valid(timers.wall() - timedelta(seconds=100))  # due at +50
    timers.advance(149)
    assert fresh.is_fresh
    timers.advance(1)
    assert not fresh.is_fresh
    assert timers.pending == 0


def test_cancel_clears_deadline(timers):
    fresh, changes = make(timers)
    fresh.mark_valid()
    fresh.cancel()
    assert timers.pending == 0
    assert not fresh.deadline_pending
    timers.advance(10_000)
    assert changes == [True]


def test_instances_are_independent(timers):
    a, a_changes = make(timers, timeout=100)
    b, b_changes = make(timers, timeout=100)
    a.mark_valid()
    timers.advance(60)
    b.mark_valid()
    timers.advance(50)
    assert not a.is_fresh
    assert b.is_fresh
    assert a_changes == [True, False]
    assert b_changes == [True]


@pytest.mark.parametrize(
    ("setting", "expected"),
    [
        (None, 10 + 120 + 20),  # integration defaults
        ({}, 150),
        ({"ble_polling_interval": 10, "ble_polling_timeout": 120, "ble_max_retries": 5}, 150),
        ({"ble_polling_interval": 5, "ble_polling_timeout": 60}, 85),  # option minimums
        ({"ble_polling_interval": 60, "ble_polling_timeout": 180}, 260),  # option maximums
        ({"ble_polling_interval": 60, "ble_polling_timeout": 60, "ble_max_retries": 10}, 140),
        ({"ble_polling_interval": "30", "ble_polling_timeout": 90.0}, 140),  # stored as str/float
        ({"ble_polling_interval": "bad", "ble_polling_timeout": None}, 150),
        ({"ble_polling_interval": 0, "ble_polling_timeout": 0}, 30),  # floor
    ],
)
def test_ble_timeout_formula(setting, expected):
    assert ble_freshness_timeout(setting) == expected


def test_ble_timeout_exceeds_a_full_poll_budget():
    """A slow but successful poll must never trip the deadline."""
    for interval in (5, 10, 30, 60):
        for polling_timeout in (60, 120, 180):
            timeout = ble_freshness_timeout(
                {"ble_polling_interval": interval, "ble_polling_timeout": polling_timeout}
            )
            assert timeout > interval + polling_timeout
            assert timeout <= 260


def test_cloud_timeout_is_bounded():
    assert 60 < CLOUD_FRESHNESS_TIMEOUT <= 900
