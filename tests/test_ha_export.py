"""Entities exported to the Hub: the catalog, the Hub's commands and the options step."""

from __future__ import annotations

import asyncio
from datetime import timedelta
import json
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from pytest_homeassistant.common import MockConfigEntry, async_fire_time_changed, async_mock_service

from custom_components.harmony_ng.const import (
    CONF_DEFAULT_ACTIVITY,
    CONF_DELAY_SECS,
    CONF_EXPORT_ENTITIES,
    CONF_MQTT_BASE_TOPIC,
    CONF_TRANSPORT,
    DOMAIN,
    TRANSPORT_MQTT,
)
from custom_components.harmony_ng.ha_export import EXPORT_ACTIONS, EXPORT_DOMAINS, service_call
from custom_components.harmony_ng.pyharmonyng import (
    CAP_HA_ENTITIES,
    HarmonyNgApiError,
    HarmonyNgConnectionError,
    Snapshot,
)
from homeassistant.core import HomeAssistant, ServiceCall
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import area_registry as ar, device_registry as dr, entity_registry as er
from homeassistant.util import dt as dt_util

from .conftest import FakeTransport
from .pyharmonyng.conftest import load_json

EXPORTED = ["light.living", "cover.blinds", "media_player.tv", "sensor.not_exportable"]


def with_capability(transport: FakeTransport) -> None:
    """Give the fake Hub the ha_entities capability."""
    data = load_json("snapshot")
    data["hub"]["capabilities"] = [*data["hub"]["capabilities"], CAP_HA_ENTITIES]
    transport.snapshot = Snapshot.from_json(data)


def catalogs(transport: FakeTransport) -> list[list[dict[str, str]]]:
    return [args[0] for name, args in transport.calls if name == "ha_catalog"]


def results(transport: FakeTransport) -> list[tuple[Any, ...]]:
    return [args for name, args in transport.calls if name == "ha_command_result"]


def ha_command(request_id: int, key: str, action: str) -> dict[str, Any]:
    return {"type": "ha_command", "requestId": request_id, "key": key, "action": action, "ts": 0}


@pytest.fixture
def exporting_entry(mock_config_entry: MockConfigEntry) -> MockConfigEntry:
    """The API entry with entities to export."""
    return MockConfigEntry(
        domain=DOMAIN,
        unique_id=mock_config_entry.unique_id,
        title=mock_config_entry.title,
        data=mock_config_entry.data,
        options={CONF_EXPORT_ENTITIES: EXPORTED},
    )


async def setup(hass: HomeAssistant, entry: MockConfigEntry) -> None:
    entry.add_to_hass(hass)
    await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)


async def test_catalog_sent_at_setup(
    hass: HomeAssistant, exporting_entry: MockConfigEntry, fake_transport: FakeTransport
) -> None:
    with_capability(fake_transport)
    area = ar.async_get(hass).async_create("Living room")
    config_entry = MockConfigEntry(domain="test")
    config_entry.add_to_hass(hass)
    device = dr.async_get(hass).async_get_or_create(
        config_entry_id=config_entry.entry_id, identifiers={("test", "tv")}
    )
    dr.async_get(hass).async_update_device(device.id, area_id=area.id)
    er.async_get(hass).async_get_or_create(
        "media_player", "test", "tv", suggested_object_id="tv", device_id=device.id
    )
    er.async_get(hass).async_get_or_create(
        "cover", "test", "blinds", suggested_object_id="blinds", original_name="Blinds"
    )
    hass.states.async_set("light.living", "on", {"friendly_name": "Living lights"})
    await setup(hass, exporting_entry)

    assert catalogs(fake_transport) == [
        [
            {"key": "light.living", "domain": "light", "name": "Living lights"},
            {"key": "cover.blinds", "domain": "cover", "name": "Blinds"},
            {
                "key": "media_player.tv",
                "domain": "media_player",
                "name": "tv",
                "area": "Living room",
            },
        ]
    ]
    assert exporting_entry.runtime_data.exporter.entity_ids == (
        "light.living",
        "cover.blinds",
        "media_player.tv",
    )


async def test_no_catalog_without_capability_or_socket(
    hass: HomeAssistant, exporting_entry: MockConfigEntry, fake_transport: FakeTransport
) -> None:
    await setup(hass, exporting_entry)
    assert catalogs(fake_transport) == []

    with_capability(fake_transport)
    fake_transport.drop()
    await exporting_entry.runtime_data.exporter.async_send_catalog()
    assert catalogs(fake_transport) == []


async def test_no_catalog_on_mqtt(
    hass: HomeAssistant,
    exporting_entry: MockConfigEntry,
    fake_transport: FakeTransport,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The Hub reports the capability over MQTT too; the commands need the WebSocket."""
    with_capability(fake_transport)
    fake_transport.name = TRANSPORT_MQTT
    await setup(hass, exporting_entry)
    assert catalogs(fake_transport) == []
    assert "refused" not in caplog.text


async def test_catalog_resent_on_reconnect_and_rename(
    hass: HomeAssistant, exporting_entry: MockConfigEntry, fake_transport: FakeTransport
) -> None:
    with_capability(fake_transport)
    registry = er.async_get(hass)
    registry.async_get_or_create("light", "test", "living", suggested_object_id="living")
    await setup(hass, exporting_entry)
    assert len(catalogs(fake_transport)) == 1

    fake_transport.drop()
    fake_transport.restore()
    await hass.async_block_till_done(wait_background_tasks=True)
    assert len(catalogs(fake_transport)) == 2

    registry.async_update_entity("light.living", name="Salon")
    await hass.async_block_till_done(wait_background_tasks=True)
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=5))
    await hass.async_block_till_done(wait_background_tasks=True)
    assert len(catalogs(fake_transport)) == 3
    assert catalogs(fake_transport)[-1][0]["name"] == "Salon"

    # an entity that is not exported changes nothing
    registry.async_get_or_create("switch", "test", "other", suggested_object_id="other")
    registry.async_update_entity("switch.other", name="Other")
    await hass.async_block_till_done(wait_background_tasks=True)
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=10))
    await hass.async_block_till_done(wait_background_tasks=True)
    assert len(catalogs(fake_transport)) == 3


async def test_catalog_refused(
    hass: HomeAssistant,
    exporting_entry: MockConfigEntry,
    fake_transport: FakeTransport,
    caplog: pytest.LogCaptureFixture,
) -> None:
    with_capability(fake_transport)
    fake_transport.errors["ha_catalog"] = HarmonyNgApiError("at most 64 entities")
    await setup(hass, exporting_entry)
    assert "refused the exported entities" in caplog.text


async def test_commands_run_services(
    hass: HomeAssistant, exporting_entry: MockConfigEntry, fake_transport: FakeTransport
) -> None:
    with_capability(fake_transport)
    await setup(hass, exporting_entry)
    toggles = async_mock_service(hass, "light", "toggle")
    dims = async_mock_service(hass, "light", "turn_on")
    opens = async_mock_service(hass, "cover", "open_cover")
    mutes = async_mock_service(hass, "media_player", "volume_mute")

    fake_transport.push(ha_command(1, "light.living", "toggle"))
    fake_transport.push(ha_command(2, "light.living", "brightness_down"))
    fake_transport.push(ha_command(3, "cover.blinds", "open"))
    hass.states.async_set("media_player.tv", "on", {"is_volume_muted": True})
    fake_transport.push(ha_command(4, "media_player.tv", "mute"))
    await hass.async_block_till_done(wait_background_tasks=True)

    assert [c.data for c in toggles] == [{"entity_id": "light.living"}]
    assert [c.data for c in dims] == [{"entity_id": "light.living", "brightness_step_pct": -10}]
    assert [c.data for c in opens] == [{"entity_id": "cover.blinds"}]
    assert [c.data for c in mutes] == [{"entity_id": "media_player.tv", "is_volume_muted": False}]
    assert sorted(results(fake_transport)) == [
        (1, True, None),
        (2, True, None),
        (3, True, None),
        (4, True, None),
    ]


async def test_commands_refused(
    hass: HomeAssistant, exporting_entry: MockConfigEntry, fake_transport: FakeTransport
) -> None:
    with_capability(fake_transport)
    await setup(hass, exporting_entry)

    async def fail(call: ServiceCall) -> None:
        raise HomeAssistantError("cover is jammed")

    hass.services.async_register("cover", "close_cover", fail)
    fake_transport.push(ha_command(5, "switch.kitchen", "toggle"))
    fake_transport.push(ha_command(6, "light.living", "open"))
    fake_transport.push(ha_command(7, "cover.blinds", "close"))
    # a service that is not there (the integration of the entity is not loaded)
    fake_transport.push(ha_command(8, "cover.blinds", "stop"))
    await hass.async_block_till_done(wait_background_tasks=True)
    answers = {r[0]: r for r in results(fake_transport)}
    assert answers[5] == (5, False, "switch.kitchen is not exported")
    assert answers[6] == (6, False, "open is not an action of light.living")
    assert answers[7] == (7, False, "cover is jammed")
    assert answers[8][1] is False


async def test_slow_service_counts_as_done(
    hass: HomeAssistant, exporting_entry: MockConfigEntry, fake_transport: FakeTransport
) -> None:
    with_capability(fake_transport)
    await setup(hass, exporting_entry)
    release = asyncio.Event()

    async def slow(call: ServiceCall) -> None:
        await release.wait()

    hass.services.async_register("light", "turn_off", slow)
    with patch("custom_components.harmony_ng.ha_export.SERVICE_WAIT", 0.01):
        ok, error = await exporting_entry.runtime_data.exporter.async_run(
            "light.living", "turn_off"
        )
    assert (ok, error) == (True, None)
    release.set()
    await hass.async_block_till_done(wait_background_tasks=True)


async def test_answer_lost(
    hass: HomeAssistant, exporting_entry: MockConfigEntry, fake_transport: FakeTransport
) -> None:
    with_capability(fake_transport)
    await setup(hass, exporting_entry)
    async_mock_service(hass, "light", "toggle")
    fake_transport.errors["ha_command_result"] = HarmonyNgConnectionError("dropped")
    fake_transport.push(ha_command(9, "light.living", "toggle"))
    await hass.async_block_till_done(wait_background_tasks=True)
    assert results(fake_transport) == [(9, True, None)]


async def test_unload_stops_answering(
    hass: HomeAssistant, exporting_entry: MockConfigEntry, fake_transport: FakeTransport
) -> None:
    with_capability(fake_transport)
    await setup(hass, exporting_entry)
    on_event = fake_transport.on_event
    await hass.config_entries.async_unload(exporting_entry.entry_id)
    await hass.async_block_till_done(wait_background_tasks=True)
    on_event_frame = ha_command(10, "light.living", "toggle")
    # the coordinator no longer has the exporter's listener
    from custom_components.harmony_ng.pyharmonyng import parse  # noqa: PLC0415

    on_event(parse(on_event_frame))
    await hass.async_block_till_done(wait_background_tasks=True)
    assert results(fake_transport) == []


def test_action_table() -> None:
    """The same domains and actions as the Hub (payload/source/ha_bridge.c)."""
    assert set(EXPORT_DOMAINS) == {
        "light",
        "switch",
        "input_boolean",
        "cover",
        "fan",
        "scene",
        "script",
        "button",
        "media_player",
        "lock",
    }
    assert {domain: list(actions) for domain, actions in EXPORT_ACTIONS.items()} == {
        "light": ["toggle", "turn_on", "turn_off", "brightness_up", "brightness_down"],
        "switch": ["toggle", "turn_on", "turn_off"],
        "input_boolean": ["toggle", "turn_on", "turn_off"],
        "cover": ["open", "stop", "close"],
        "fan": ["toggle", "turn_on", "turn_off", "speed_up", "speed_down"],
        "scene": ["run"],
        "script": ["run"],
        "button": ["run"],
        "media_player": ["play_pause", "volume_up", "volume_down", "mute", "turn_on", "turn_off"],
        "lock": ["lock", "unlock"],
    }


async def test_service_call_mute_without_state(hass: HomeAssistant) -> None:
    call = service_call(hass, "media_player.tv", "mute")
    assert call is not None
    assert dict(call.data) == {"is_volume_muted": True}
    assert service_call(hass, "media_player.tv", "nope") is None


# Options


async def test_options_export_step(hass: HomeAssistant, init_integration: MockConfigEntry) -> None:
    entry = init_integration
    result = await hass.config_entries.options.async_init(entry.entry_id)
    result = await hass.config_entries.options.async_configure(
        result["flow_id"], {CONF_DEFAULT_ACTIVITY: "Watch TV", CONF_DELAY_SECS: 0.2}
    )
    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "export"

    too_many = [f"switch.s{i}" for i in range(65)]
    result = await hass.config_entries.options.async_configure(
        result["flow_id"], {CONF_EXPORT_ENTITIES: too_many}
    )
    assert result["errors"] == {CONF_EXPORT_ENTITIES: "too_many_entities"}

    result = await hass.config_entries.options.async_configure(
        result["flow_id"], {CONF_EXPORT_ENTITIES: ["light.living"]}
    )
    await hass.async_block_till_done(wait_background_tasks=True)
    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert entry.options == {
        CONF_DEFAULT_ACTIVITY: "Watch TV",
        CONF_DELAY_SECS: 0.2,
        CONF_EXPORT_ENTITIES: ["light.living"],
    }


async def test_options_mqtt_skips_export(hass: HomeAssistant) -> None:
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="hub-mqtt",
        data={CONF_TRANSPORT: TRANSPORT_MQTT, CONF_MQTT_BASE_TOPIC: "harmony/hub"},
        options={CONF_EXPORT_ENTITIES: ["light.living"]},
    )
    entry.add_to_hass(hass)
    with patch("custom_components.harmony_ng.async_setup_entry", return_value=None):
        result = await hass.config_entries.options.async_init(entry.entry_id)
        result = await hass.config_entries.options.async_configure(
            result["flow_id"], {CONF_DEFAULT_ACTIVITY: "previous", CONF_DELAY_SECS: 0.4}
        )
        await hass.async_block_till_done(wait_background_tasks=True)
    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert entry.options[CONF_EXPORT_ENTITIES] == ["light.living"]


def test_export_strings_have_no_tags() -> None:
    """Home Assistant's frontend reads `<word>` in a translation as a tag (UNCLOSED_TAG)."""
    strings = json.loads(
        (
            Path(__file__).parent.parent / "custom_components/harmony_ng/translations/en.json"
        ).read_text()
    )
    text = json.dumps(strings["options"])
    assert "<" not in text
    assert ">" not in text
