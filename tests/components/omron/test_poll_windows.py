"""Tests for daily polling windows."""

from datetime import time, timedelta
from unittest.mock import Mock, patch

import pytest

from homeassistant.util import dt as dt_util

from custom_components.omron.poll_windows import (
    async_setup_poll_windows,
    in_poll_window,
)


@pytest.mark.parametrize(
    ("clock", "expected"),
    [
        (time(5, 59, 59), False),
        (time(6), True),
        (time(7, 59, 59), True),
        (time(8), False),
        (time(12), False),
        (time(18), True),
        (time(20, 59, 59), True),
        (time(21), False),
    ],
)
def test_daily_windows(clock, expected):
    windows = ((time(6), time(8)), (time(18), time(21)))
    assert in_poll_window(clock, windows) is expected


def test_midnight_and_overlap():
    windows = ((time(23), time(1)), (time(0, 30), time(2, 30)))
    assert in_poll_window(time(0), windows)
    assert in_poll_window(time(1, 45), windows)
    assert not in_poll_window(time(2, 30), windows)


def test_equal_endpoints_disable_window():
    windows = ((time(6), time(6)), (time(18), time(21)))
    assert not in_poll_window(time(6), windows)
    assert in_poll_window(time(18), windows)


def test_window_timer_lifecycle():
    hass = Mock()
    entry = Mock()
    entry.options = {}
    runtime = entry.runtime_data
    runtime.unloading = False
    runtime.session_lock.locked.return_value = False
    runtime.background_tasks = set()
    task = entry.async_create_background_task.return_value
    task.done.return_value = True
    now = dt_util.now().replace(hour=12, minute=0, second=0, microsecond=0)

    with (
        patch("custom_components.omron.poll_windows.dt_util.now", return_value=now),
        patch("custom_components.omron.poll_windows.async_track_time_change") as clock,
        patch(
            "custom_components.omron.poll_windows.async_track_time_interval"
        ) as timer,
    ):
        async_setup_poll_windows(hass, entry, 600)
        reconcile = clock.call_args.args[1]
        entry.async_create_background_task.assert_not_called()
        timer.assert_not_called()

        morning = now.replace(hour=6)
        reconcile(morning)
        entry.async_create_background_task.assert_called_once()
        assert timer.call_args.args[2] == timedelta(seconds=600)
        poll = timer.call_args.args[1]
        poll(morning + timedelta(minutes=10))
        assert entry.async_create_background_task.call_count == 2

        reconcile(now.replace(hour=8))
        timer.return_value.assert_called_once()
        poll(now)
        assert entry.async_create_background_task.call_count == 2

        reconcile(now.replace(hour=18))
        assert entry.async_create_background_task.call_count == 3
        assert timer.call_count == 2
        stop = entry.async_on_unload.call_args.args[0]
        stop()
        assert timer.return_value.call_count == 2
        clock.return_value.assert_called_once()
        reconcile(morning)
        assert entry.async_create_background_task.call_count == 3
