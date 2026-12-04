"""Stored-record sync: every measurement the cuff took between two polls (#234).

The cuff keeps its measurements in EEPROM, but a poll only surfaces the newest.
The parser reads the ones in between; this module hands each to Home Assistant
as an ``omron_measurement`` event and remembers how far it got, so the next
poll starts after it.
"""

from __future__ import annotations

import asyncio
import hashlib
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from statistics import mean
import logging
from typing import TYPE_CHECKING, Any

from homeassistant.core import HomeAssistant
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
    if pending.get("full_memory_scan"):
        # Only opaque fingerprints are kept, never a second measurement archive.
        store = _store(hass, entry.entry_id)
        stored = await store.async_load()
        previous = set(stored.get("seen", [])) if isinstance(stored, dict) else set()
        current = set()
        fresh = []
        for event in events:
            key = "|".join(
                str(event.get(field))
                for field in ("user", "device_time", "sys", "dia", "bpm")
            )
            fingerprint = hashlib.sha256(key.encode()).hexdigest()
            if fingerprint not in previous and fingerprint not in current:
                fresh.append(event)
            current.add(fingerprint)
        for event in fresh:
            hass.bus.async_fire(
                EVENT_MEASUREMENT,
                {
                    "device_id": device.id if device else None,
                    "address": entry.runtime_data.address,
                    **event,
                },
            )
        # Re-import complete hourly groups rather than adding duplicate rows.
        # The oldest hour may become incomplete as the cuff ring wraps.
        if current and current != previous:
            await store.async_save({"seen": sorted(current)})
        await _async_import_evolv_entity_statistics(hass, entry, events)
        return
    for event in events:
        hass.bus.async_fire(
            EVENT_MEASUREMENT,
            {
                "device_id": device.id if device else None,
                "address": entry.runtime_data.address,
                **event,
            },
        )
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


def _publish_evolv_statistics(
    hass: HomeAssistant,
    entry: OmronConfigEntry,
    events: list[dict[str, Any]],
    *,
    skip_oldest: bool,
) -> None:
    """Import hourly measured-value summaries into the native Recorder."""
    if "recorder" not in hass.config.components:
        return
    from homeassistant.components.recorder.models import StatisticMeanType
    from homeassistant.components.recorder.statistics import (
        async_add_external_statistics,
    )

    groups = defaultdict(list)
    for event in events:
        try:
            stamp = datetime.fromisoformat(event["measured_at"])
            if stamp.utcoffset() is None:
                continue
            hour = stamp.astimezone(timezone.utc).replace(
                minute=0, second=0, microsecond=0
            )
        except (ValueError, TypeError, KeyError):
            continue
        groups[hour].append(event)

    if skip_oldest and groups:
        groups.pop(min(groups))
    address = entry.runtime_data.address.replace(":", "").lower()
    for field, name, unit, unit_class in (
        ("sys", "systolic", "mmHg", "pressure"),
        ("dia", "diastolic", "mmHg", "pressure"),
        ("bpm", "pulse", "bpm", None),
    ):
        rows = []
        for hour, records in sorted(groups.items()):
            values = [
                record[field]
                for record in records
                if isinstance(record.get(field), (int, float))
            ]
            if values:
                rows.append(
                    {
                        "start": hour,
                        "mean": mean(values),
                        "min": min(values),
                        "max": max(values),
                    }
                )
        if rows:
            async_add_external_statistics(
                hass,
                {
                    "source": DOMAIN,
                    "statistic_id": f"{DOMAIN}:{address}_{name}",
                    "name": f"Omron {address} {name}",
                    "unit_of_measurement": unit,
                    "unit_class": unit_class,
                    "mean_type": StatisticMeanType.ARITHMETIC,
                    "has_sum": False,
                },
                rows,
            )


async def _async_import_evolv_entity_statistics(
    hass: HomeAssistant, entry: OmronConfigEntry, events: list[dict[str, Any]]
) -> None:
    """Fill missing completed hours of the existing sensor statistics."""
    if "recorder" not in hass.config.components:
        return
    from homeassistant.components.recorder import get_instance
    from homeassistant.components.recorder.models import StatisticMeanType
    from homeassistant.components.recorder.statistics import (
        async_import_statistics,
        get_metadata,
        statistics_during_period,
    )
    from homeassistant.helpers import entity_registry as er

    registry = er.async_get(hass)
    entities = er.async_entries_for_config_entry(registry, entry.entry_id)
    address = entry.runtime_data.address.replace(":", "").lower()
    cutoff = datetime.now(timezone.utc).replace(
        minute=0, second=0, microsecond=0
    ) - timedelta(hours=1)
    recorder = get_instance(hass)
    for field, key, legacy, unit, unit_class in (
        ("sys", "blood_pressure_systolic", "systolic", "mmHg", "pressure"),
        ("dia", "blood_pressure_diastolic", "diastolic", "mmHg", "pressure"),
        ("bpm", "heart_rate", "pulse", "bpm", None),
    ):
        matches = [
            entity
            for entity in entities
            if entity.domain == "sensor"
            and entity.platform == DOMAIN
            and (
                entity.unique_id.endswith("_" + key)
                or entity.translation_key == key
            )
            and entity.disabled_by is None
        ]
        if len(matches) != 1:
            _LOGGER.warning(
                "EVOLV history: expected one sensor for %s, found %d", key, len(matches)
            )
            continue
        entity_id = matches[0].entity_id
        old_id = f"{DOMAIN}:{address}_{legacy}"
        try:
            stored = await recorder.async_add_executor_job(
                statistics_during_period,
                hass,
                datetime(2000, 1, 1, tzinfo=timezone.utc),
                cutoff,
                {entity_id, old_id},
                "hour",
                None,
                {"mean", "min", "max"},
            )
            metadata = await recorder.async_add_executor_job(
                lambda: get_metadata(hass, statistic_ids={entity_id})
            )
            existing = {row["start"] for row in stored.get(entity_id, [])}
            candidates = {}
            for row in stored.get(old_id, []):
                if all(row.get(k) is not None for k in ("mean", "min", "max")):
                    candidates[row["start"]] = {
                        k: row[k] for k in ("mean", "min", "max")
                    }
            groups = defaultdict(list)
            for event in events:
                try:
                    stamp = datetime.fromisoformat(event["measured_at"])
                    if stamp.utcoffset() is None:
                        continue
                    hour = stamp.astimezone(timezone.utc).replace(
                        minute=0, second=0, microsecond=0
                    )
                except (ValueError, TypeError, KeyError):
                    continue
                value = event.get(field)
                if hour < cutoff and isinstance(value, (int, float)):
                    groups[hour.timestamp()].append(value)
            for stamp, values in groups.items():
                candidates.setdefault(
                    stamp,
                    {"mean": mean(values), "min": min(values), "max": max(values)},
                )
            rows = [
                {"start": datetime.fromtimestamp(stamp, timezone.utc), **values}
                for stamp, values in sorted(candidates.items())
                if stamp not in existing and stamp < cutoff.timestamp()
            ]
            _LOGGER.info(
                "EVOLV history: %s has %d existing hours, %d missing hours",
                entity_id,
                len(existing),
                len(rows),
            )
            if not rows:
                continue
            meta = metadata.get(entity_id)
            if meta is not None:
                target = dict(meta[1])
                if target.get("unit_of_measurement") != unit:
                    _LOGGER.warning(
                        "EVOLV history: unit mismatch for %s: %s",
                        entity_id,
                        target.get("unit_of_measurement"),
                    )
                    continue
                if target.get("source") != "recorder":
                    _LOGGER.warning(
                        "EVOLV history: unexpected source for %s", entity_id
                    )
                    continue
            else:
                target = {
                    "source": "recorder",
                    "statistic_id": entity_id,
                    "name": None,
                    "unit_of_measurement": unit,
                    "unit_class": unit_class,
                    "mean_type": StatisticMeanType.ARITHMETIC,
                    "has_sum": False,
                }
            async_import_statistics(hass, target, rows)
            _LOGGER.info("EVOLV history: queued %d hours for %s", len(rows), entity_id)
        except Exception:
            _LOGGER.exception("EVOLV historical import failed for %s", entity_id)
