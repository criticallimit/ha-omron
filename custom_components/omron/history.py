"""Stored-record sync: every measurement the cuff took between two polls (#234).

The cuff keeps its measurements in EEPROM, but a poll only surfaces the newest.
The parser reads the ones in between; this module hands each to Home Assistant
as an ``omron_measurement`` event and remembers how far it got, so the next
poll starts after it.
"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

from homeassistant.core import HomeAssistant, ServiceCall, SupportsResponse, callback
from homeassistant.exceptions import HomeAssistantError
import voluptuous as vol
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.device_registry import CONNECTION_BLUETOOTH
from homeassistant.helpers.storage import Store
from sensor_state_data import SensorUpdate

from .const import DOMAIN

if TYPE_CHECKING:
    from .types import OmronConfigEntry

_LOGGER = logging.getLogger(__name__)

EVENT_MEASUREMENT = "omron_measurement"
STORE_VERSION = 1


def _store(hass: HomeAssistant, entry_id: str) -> Store[dict[str, Any]]:
    # Not entry.data: updating it fires the update listener, which reloads
    # the integration in the middle of the poll that wrote it.
    return Store(hass, STORE_VERSION, f"{DOMAIN}.history_{entry_id}")


def _int_map(raw: Any) -> dict[int, int]:
    """``{"1": 5}`` from the Store back to ``{1: 5}``, dropping anything odd."""
    result: dict[int, int] = {}
    if isinstance(raw, dict):
        for key, value in raw.items():
            try:
                result[int(key)] = int(value)
            except (TypeError, ValueError):
                continue
    return result


async def async_load_history_state(
    hass: HomeAssistant, entry_id: str
) -> tuple[dict[int, int], dict[int, int]]:
    """Per user (1-based): the last cuff sequence handled, and the newest one shown.

    Both are empty before the first sync.
    """
    stored = await _store(hass, entry_id).async_load()
    if not isinstance(stored, dict):
        return {}, {}
    return _int_map(stored.get("last_seq")), _int_map(stored.get("shown"))


async def async_setup_history(
    hass: HomeAssistant,
    entry_id: str,
    device_data,
    *,
    supported: bool,
    enabled: bool,
) -> None:
    """Switch the parser's stored-record sync on or off for this entry.

    Off leaves the parser untouched, so a poll does exactly what it did before
    the feature existed. The saved position is dropped, so turning it on later
    starts from the cuff's counter instead of replaying what piled up.
    """
    if not supported:
        return
    if enabled:
        (
            device_data.history_last_seq,
            device_data.history_shown,
        ) = await async_load_history_state(hass, entry_id)
    else:
        await async_remove_history(hass, entry_id)


async def async_remove_history(hass: HomeAssistant, entry_id: str) -> None:
    """Forget the sync position of a removed entry."""
    await _store(hass, entry_id).async_remove()


async def async_push_history_updates(
    poll_coordinator, updates: list[SensorUpdate], merge
) -> None:
    """Give each older record its own state change, oldest first.

    Yielding after each one lets the state machine (and the recorder) see them
    as separate changes before the poll's own, newest result lands.
    """
    for update in updates:
        previous = poll_coordinator.data
        poll_coordinator.async_set_updated_data(
            merge(previous, update) if previous is not None else update
        )
        await asyncio.sleep(0)


def async_entry_device(hass: HomeAssistant, entry: OmronConfigEntry):
    """The entry's own (main) device, or None before it is registered."""
    registry = dr.async_get(hass)
    connection = (CONNECTION_BLUETOOTH, entry.runtime_data.address)
    if hasattr(registry, "async_get_device_by_connection"):
        return registry.async_get_device_by_connection(connection, entry.entry_id)
    # Home Assistant added the entry-scoped lookup after our minimum
    # supported version (2025.12.0).
    return registry.async_get_device(connections={connection})


async def async_publish_history(hass: HomeAssistant, entry: OmronConfigEntry) -> None:
    """Fire one event per synced record, then remember the new position."""
    device_data = entry.runtime_data.device_data
    pending = device_data.pending_history
    if pending is None:
        return
    device_data.pending_history = None
    device = async_entry_device(hass, entry)
    events = pending["events"]
    archive_store = None
    archive = {}
    if pending.get("full_memory_scan"):
        # Separate from the cursor store: disabling sync must not erase the archive.
        archive_store = _archive_store(hass, entry.entry_id)
        stored = await archive_store.async_load()
        if isinstance(stored, dict):
            archive = stored
        fresh = []
        for event in events:
            key = "|".join(
                str(event.get(field))
                for field in ("user", "device_time", "sys", "dia", "bpm")
            )
            if key not in archive:
                archive[key] = event
                fresh.append(event)
        events = fresh
    for event in events:
        hass.bus.async_fire(
            EVENT_MEASUREMENT,
            {
                "device_id": device.id if device else None,
                "address": entry.runtime_data.address,
                **event,
            },
        )
    if archive_store is not None and events:
        await archive_store.async_save(archive)
    # After the events, so a crash in between replays them (at least once)
    # instead of dropping them.
    last_seq = {**(device_data.history_last_seq or {}), **pending["next_seq"]}
    shown = {**device_data.history_shown, **pending.get("shown", {})}
    # Most polls change nothing (no new record); do not
    # rewrite the file for those.
    if last_seq != device_data.history_last_seq or shown != device_data.history_shown:
        await _store(hass, entry.entry_id).async_save(
            {
                "last_seq": {str(user): seq for user, seq in last_seq.items()},
                "shown": {str(user): seq for user, seq in shown.items()},
            }
        )
    device_data.history_last_seq = last_seq
    device_data.history_shown = shown
    if events:
        _LOGGER.debug(
            "Published %d stored measurement(s) for %s",
            len(events),
            entry.entry_id,
        )


def _archive_store(hass: HomeAssistant, entry_id: str) -> Store[dict[str, Any]]:
    """Return the private, local measurement archive."""
    return Store(hass, STORE_VERSION, f"{DOMAIN}.archive_{entry_id}")


async def async_remove_archive(hass: HomeAssistant, entry_id: str) -> None:
    """Remove archived health data when the configuration entry is removed."""
    await _archive_store(hass, entry_id).async_remove()


@callback
def async_register_archive_service(hass: HomeAssistant) -> None:
    """Expose the archive as a read-only action with a response."""
    async def get_measurement_archive(call: ServiceCall) -> dict[str, Any]:
        entry_id = call.data["config_entry_id"]
        entry = hass.config_entries.async_get_entry(entry_id)
        if entry is None or entry.domain != DOMAIN:
            raise HomeAssistantError("Unknown Omron configuration entry")
        stored = await _archive_store(hass, entry_id).async_load()
        records = list(stored.values()) if isinstance(stored, dict) else []
        records.sort(key=lambda event: event.get("measured_at") or "")
        return {"count": len(records), "measurements": records}

    hass.services.async_register(
        DOMAIN,
        "get_measurement_archive",
        get_measurement_archive,
        schema=vol.Schema({vol.Required("config_entry_id"): str}),
        supports_response=SupportsResponse.ONLY,
    )
