"""Home Assistant entities exported to the Hub (firmware capability `ha_entities`).

The user picks entities in the options. They go to the Hub as a catalog over the WebSocket the
integration already holds (`ha_catalog`): at setup, after every reconnect, and when an exported
entity is renamed or moved. The Hub keeps one "Home Assistant" device whose commands are the
entities' actions; sending one is an `ha_command` event on the same socket, which this module
answers by calling the entity's service and replying with `ha_command_result`. No token on the
Hub, no MQTT topic, no automation.

The domain and action table is the same on the Hub (payload/source/ha_bridge.c).
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
import logging
from typing import Any, Final

import probatio

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import ATTR_ENTITY_ID
from homeassistant.core import Context, Event, HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import area_registry as ar, device_registry as dr, entity_registry as er
from homeassistant.helpers.debounce import Debouncer

from .const import CONF_EXPORT_ENTITIES, TRANSPORT_API
from .coordinator import HarmonyNgCoordinator
from .pyharmonyng import CAP_HA_ENTITIES, HaCommandEvent, HarmonyNgError

_LOGGER = logging.getLogger(__name__)

CATALOG_MAX: Final = 64
"""The Hub keeps at most this many entities."""
SERVICE_WAIT: Final = 1.5
"""Seconds to wait for a service before answering; the Hub waits 2 s for the answer."""
RESEND_COOLDOWN: Final = 2.0


@dataclass(frozen=True, slots=True)
class ServiceCall:
    """The service an entity action runs."""

    domain: str
    service: str
    data: Mapping[str, Any] = field(default_factory=dict)


def _onoff(domain: str) -> dict[str, ServiceCall]:
    return {
        "toggle": ServiceCall(domain, "toggle"),
        "turn_on": ServiceCall(domain, "turn_on"),
        "turn_off": ServiceCall(domain, "turn_off"),
    }


EXPORT_ACTIONS: Final[Mapping[str, Mapping[str, ServiceCall]]] = {
    "light": {
        **_onoff("light"),
        "brightness_up": ServiceCall("light", "turn_on", {"brightness_step_pct": 10}),
        "brightness_down": ServiceCall("light", "turn_on", {"brightness_step_pct": -10}),
    },
    "switch": _onoff("switch"),
    "input_boolean": _onoff("input_boolean"),
    "cover": {
        "open": ServiceCall("cover", "open_cover"),
        "stop": ServiceCall("cover", "stop_cover"),
        "close": ServiceCall("cover", "close_cover"),
    },
    "fan": {
        **_onoff("fan"),
        "speed_up": ServiceCall("fan", "increase_speed"),
        "speed_down": ServiceCall("fan", "decrease_speed"),
    },
    "scene": {"run": ServiceCall("scene", "turn_on")},
    "script": {"run": ServiceCall("script", "turn_on")},
    "button": {"run": ServiceCall("button", "press")},
    "media_player": {
        "play_pause": ServiceCall("media_player", "media_play_pause"),
        "volume_up": ServiceCall("media_player", "volume_up"),
        "volume_down": ServiceCall("media_player", "volume_down"),
        # The data is filled in from the entity's state: mute flips it
        "mute": ServiceCall("media_player", "volume_mute"),
        "turn_on": ServiceCall("media_player", "turn_on"),
        "turn_off": ServiceCall("media_player", "turn_off"),
    },
    "lock": {
        "lock": ServiceCall("lock", "lock"),
        "unlock": ServiceCall("lock", "unlock"),
    },
}

EXPORT_DOMAINS: Final = tuple(EXPORT_ACTIONS)

type CommandListener = Callable[[HaCommandEvent], None]


def entity_domain(entity_id: str) -> str:
    """Return the domain of an entity id."""
    return entity_id.partition(".")[0]


def service_call(hass: HomeAssistant, entity_id: str, action: str) -> ServiceCall | None:
    """Return the service an exported entity's action runs, None for an unknown action."""
    call = EXPORT_ACTIONS.get(entity_domain(entity_id), {}).get(action)
    if call is None or call.service != "volume_mute":
        return call
    state = hass.states.get(entity_id)
    muted = bool(state and state.attributes.get("is_volume_muted"))
    return ServiceCall(call.domain, call.service, {"is_volume_muted": not muted})


class HaEntityExporter:
    """Sends the catalog and answers the Hub's commands for one config entry."""

    def __init__(
        self, hass: HomeAssistant, entry: ConfigEntry, coordinator: HarmonyNgCoordinator
    ) -> None:
        """Keep the entity ids the options export."""
        self._hass = hass
        self._entry = entry
        self._coordinator = coordinator
        self._entity_ids: tuple[str, ...] = tuple(
            entity_id
            for entity_id in entry.options.get(CONF_EXPORT_ENTITIES, ())
            if entity_domain(entity_id) in EXPORT_ACTIONS
        )[:CATALOG_MAX]
        self._unsubs: list[Callable[[], None]] = []
        self._resend = Debouncer(
            hass,
            _LOGGER,
            cooldown=RESEND_COOLDOWN,
            immediate=False,
            function=self.async_send_catalog,
        )

    @property
    def entity_ids(self) -> tuple[str, ...]:
        """Return the exported entity ids."""
        return self._entity_ids

    @callback
    def async_start(self) -> None:
        """Send the catalog now and whenever it may have changed; answer commands."""
        self._unsubs.append(self._coordinator.async_add_ha_command_listener(self._handle_command))
        self._unsubs.append(self._coordinator.async_add_reconnect_listener(self._schedule_send))
        self._unsubs.append(
            self._hass.bus.async_listen(
                er.EVENT_ENTITY_REGISTRY_UPDATED,
                self._handle_registry_update,
                event_filter=self._registry_update_filter,
            )
        )
        self._schedule_send()

    @callback
    def async_stop(self) -> None:
        """Stop listening; the Hub keeps the catalog it has."""
        while self._unsubs:
            self._unsubs.pop()()
        self._resend.async_shutdown()

    @callback
    def _schedule_send(self) -> None:
        self._entry.async_create_background_task(
            self._hass, self.async_send_catalog(), "harmony_ng ha_catalog"
        )

    @callback
    def _registry_update_filter(self, event_data: Mapping[str, Any]) -> bool:
        return event_data.get("entity_id") in self._entity_ids

    @callback
    def _handle_registry_update(self, event: Event[er.EventEntityRegistryUpdatedData]) -> None:
        self._resend.async_schedule_call()

    def catalog(self) -> list[dict[str, str]]:
        """Return the catalog: key, domain, name and area of every exported entity."""
        ent_reg = er.async_get(self._hass)
        dev_reg = dr.async_get(self._hass)
        area_reg = ar.async_get(self._hass)
        entities: list[dict[str, str]] = []
        for entity_id in self._entity_ids:
            state = self._hass.states.get(entity_id)
            entry = ent_reg.async_get(entity_id)
            name = state.name if state is not None else None
            if not name and entry is not None:
                name = entry.name or entry.original_name
            area_id = entry.area_id if entry is not None else None
            if area_id is None and entry is not None and entry.device_id is not None:
                device = dev_reg.async_get(entry.device_id)
                area_id = device.area_id if device is not None else None
            area = area_reg.async_get_area(area_id) if area_id else None
            item = {
                "key": entity_id,
                "domain": entity_domain(entity_id),
                "name": str(name or entity_id.partition(".")[2]),
            }
            if area is not None:
                item["area"] = area.name
            entities.append(item)
        return entities

    async def async_send_catalog(self) -> None:
        """Send the catalog when the Hub supports it and the socket is up.

        Only the API transport: the Hub sends the entities' commands back on the WebSocket,
        so on MQTT there is nothing to send (the Hub may still report the capability there).
        """
        transport = self._coordinator.transport
        if (
            transport.name != TRANSPORT_API
            or not transport.connected
            or CAP_HA_ENTITIES not in transport.capabilities
        ):
            return
        catalog = self.catalog()
        try:
            count = await transport.ha_catalog(catalog)
        except HarmonyNgError as err:
            _LOGGER.warning("(async_send_catalog): the Hub refused the exported entities: %s", err)
            return
        _LOGGER.debug("(async_send_catalog) [count=%s]: exported entities sent", count)

    @callback
    def _handle_command(self, event: HaCommandEvent) -> None:
        self._entry.async_create_background_task(
            self._hass, self._async_answer(event), "harmony_ng ha_command"
        )

    async def _async_answer(self, event: HaCommandEvent) -> None:
        ok, error = await self.async_run(event.key, event.action)
        try:
            await self._coordinator.transport.ha_command_result(event.request_id, ok, error)
        except HarmonyNgError as err:
            _LOGGER.debug(
                "(_async_answer) [request=%s]: answer not sent: %s", event.request_id, err
            )

    async def async_run(self, entity_id: str, action: str) -> tuple[bool, str | None]:
        """Run an exported entity's action; return whether it ran and the error if not.

        A service still running after SERVICE_WAIT keeps running and counts as done, so the
        Hub's caller gets its answer within its own 2 s.
        """
        if entity_id not in self._entity_ids:
            return False, f"{entity_id} is not exported"
        call = service_call(self._hass, entity_id, action)
        if call is None:
            return False, f"{action} is not an action of {entity_id}"
        data = {ATTR_ENTITY_ID: entity_id, **call.data}
        task = self._entry.async_create_background_task(
            self._hass,
            self._hass.services.async_call(
                call.domain, call.service, data, blocking=True, context=Context()
            ),
            f"harmony_ng {call.domain}.{call.service}",
        )
        done, _ = await asyncio.wait({task}, timeout=SERVICE_WAIT)
        if not done:
            return True, None
        try:
            task.result()
        except (HomeAssistantError, probatio.Invalid) as err:
            _LOGGER.debug("(async_run) [entity=%s, action=%s]: %s", entity_id, action, err)
            return False, str(err) or type(err).__name__
        return True, None
