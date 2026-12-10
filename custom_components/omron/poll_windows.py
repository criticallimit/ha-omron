"""Limit scheduled BLE polling to two daily local-time windows."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime, time, timedelta

from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.event import (
    async_track_time_change,
    async_track_time_interval,
)
from homeassistant.util import dt as dt_util

from .const import (
    CONF_POLL_EVENING_END,
    CONF_POLL_EVENING_START,
    CONF_POLL_MORNING_END,
    CONF_POLL_MORNING_START,
    DEFAULT_POLL_EVENING_END,
    DEFAULT_POLL_EVENING_START,
    DEFAULT_POLL_MORNING_END,
    DEFAULT_POLL_MORNING_START,
    DOMAIN,
)
from .types import OmronConfigEntry

_SECONDS_PER_DAY = 86400


def _seconds(value: time) -> int:
    return value.hour * 3600 + value.minute * 60 + value.second


def in_poll_window(now: time, windows: tuple[tuple[time, time], ...]) -> bool:
    """Check the union of half-open windows, including midnight.

    Equal start and end disable that window.
    """
    return any(
        (_seconds(now) - _seconds(start)) % _SECONDS_PER_DAY
        < (_seconds(end) - _seconds(start)) % _SECONDS_PER_DAY
        for start, end in windows
    )


@callback
def async_setup_poll_windows(
    hass: HomeAssistant, entry: OmronConfigEntry, scan_interval: int
) -> None:
    """Start an interval timer only while a daily window is active."""
    runtime = entry.runtime_data
    options = entry.options

    def read_time(key: str, default: str) -> time:
        return time.fromisoformat(options.get(key, default))

    windows = (
        (
            read_time(CONF_POLL_MORNING_START, DEFAULT_POLL_MORNING_START),
            read_time(CONF_POLL_MORNING_END, DEFAULT_POLL_MORNING_END),
        ),
        (
            read_time(CONF_POLL_EVENING_START, DEFAULT_POLL_EVENING_START),
            read_time(CONF_POLL_EVENING_END, DEFAULT_POLL_EVENING_END),
        ),
    )
    cancel_interval: Callable[[], None] | None = None
    task: asyncio.Task | None = None
    stopped = False

    def active(now: datetime) -> bool:
        return in_poll_window(dt_util.as_local(now).time(), windows)

    @callback
    def poll(now: datetime) -> None:
        nonlocal task
        if stopped or runtime.unloading or not active(now):
            return
        if task is not None and not task.done():
            return
        if runtime.session_lock.locked():
            return
        task = entry.async_create_background_task(
            hass, runtime.poll_coordinator.async_refresh(), f"{DOMAIN} window poll"
        )
        runtime.background_tasks.add(task)
        task.add_done_callback(runtime.background_tasks.discard)

    @callback
    def reconcile(now: datetime) -> None:
        nonlocal cancel_interval
        if stopped or runtime.unloading:
            return
        if active(now):
            if cancel_interval is None:
                poll(now)
                cancel_interval = async_track_time_interval(
                    hass, poll, timedelta(seconds=scan_interval)
                )
        elif cancel_interval is not None:
            cancel_interval()
            cancel_interval = None

    # A local-clock check does not connect to Bluetooth. It also recovers
    # after skipped/repeated wall-clock times (DST) or a time-zone change.
    cancel_clock = async_track_time_change(hass, reconcile, second=0)
    # Honor non-minute-aligned start/end times too.
    cancel_boundaries = []
    for seconds in {_seconds(value) for pair in windows for value in pair}:
        hour, remainder = divmod(seconds, 3600)
        minute, second = divmod(remainder, 60)
        if second:
            cancel_boundaries.append(
                async_track_time_change(
                    hass, reconcile, hour=hour, minute=minute, second=second
                )
            )

    @callback
    def stop() -> None:
        nonlocal stopped, cancel_interval
        stopped = True
        cancel_clock()
        for cancel in cancel_boundaries:
            cancel()
        if cancel_interval is not None:
            cancel_interval()
            cancel_interval = None

    entry.async_on_unload(stop)
    reconcile(dt_util.now())
