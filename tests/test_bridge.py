"""Change-filter tests: what actually reaches NATS and what is suppressed."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any, cast

from nats_bridge_core import Publisher

from miele_nats_bridge.bridge import MieleBridge
from miele_nats_bridge.client import MieleClient
from miele_nats_bridge.config import ApplianceConfig, Settings
from miele_nats_bridge.metrics import Metrics

# The Tellerwärmer switched off, drifting: this is the payload that produced 69 %
# of all archived rows before the threshold existed.
IDLE_WARMER: dict[str, Any] = {
    "status": 1,
    "status_name": "Aus",
    "temperature_c": 28.31,
    "failure": False,
    "info": False,
    "remote_control": True,
}


class _FakePublisher:
    def __init__(self) -> None:
        self.calls: list[tuple[object, str, dict[str, Any]]] = []

    def enqueue(self, ctx: object, subject: str, payload: dict[str, Any]) -> bool:
        self.calls.append((ctx, subject, payload))
        return True

    @property
    def sent(self) -> list[dict[str, Any]]:
        return [payload for *_, payload in self.calls]


def _bridge(threshold: float = 0.5) -> tuple[MieleBridge, _FakePublisher]:
    publisher = _FakePublisher()
    bridge = MieleBridge(
        settings=Settings(temperature_min_delta_c=threshold),
        appliances=[ApplianceConfig(device_id="000175853376", name="tellerwaermer")],
        client=cast(MieleClient, None),
        publisher=cast(Publisher, publisher),
        metrics=cast(Metrics, None),
    )
    return bridge, publisher


def _feed(bridge: MieleBridge, payload: dict[str, Any]) -> None:
    appliance = bridge._by_id["000175853376"]
    bridge._publish_if_changed(appliance, "state", appliance.state_subject, payload)


def test_first_payload_is_published() -> None:
    bridge, publisher = _bridge()
    _feed(bridge, IDLE_WARMER)
    assert publisher.calls == [
        (("tellerwaermer", "state"), "miele.tellerwaermer.state", IDLE_WARMER)
    ]


def test_identical_payload_is_suppressed() -> None:
    bridge, publisher = _bridge()
    _feed(bridge, IDLE_WARMER)
    _feed(bridge, dict(IDLE_WARMER))
    assert len(publisher.sent) == 1


def test_sub_threshold_drift_is_suppressed() -> None:
    bridge, publisher = _bridge()
    _feed(bridge, IDLE_WARMER)
    for celsius in (28.30, 28.25, 28.20, 28.11):
        _feed(bridge, {**IDLE_WARMER, "temperature_c": celsius})
    assert len(publisher.sent) == 1


def test_drift_publishes_once_it_crosses_the_threshold() -> None:
    """Sub-threshold steps must accumulate against the last *published* value."""
    bridge, publisher = _bridge()
    _feed(bridge, IDLE_WARMER)
    for celsius in (28.10, 27.90, 27.81):
        _feed(bridge, {**IDLE_WARMER, "temperature_c": celsius})
    assert [p["temperature_c"] for p in publisher.sent] == [28.31, 27.81]


def test_non_temperature_change_always_publishes() -> None:
    bridge, publisher = _bridge()
    _feed(bridge, IDLE_WARMER)
    _feed(bridge, {**IDLE_WARMER, "status": 5, "status_name": "In Betrieb"})
    assert len(publisher.sent) == 2


def test_appearing_field_publishes() -> None:
    """An oven switching on adds temperature_c, which the key comparison catches."""
    bridge, publisher = _bridge()
    _feed(bridge, IDLE_WARMER)
    _feed(bridge, {**IDLE_WARMER, "target_temperature_c": 75.0})
    assert len(publisher.sent) == 2


def test_threshold_zero_restores_exact_comparison() -> None:
    bridge, publisher = _bridge(threshold=0.0)
    _feed(bridge, IDLE_WARMER)
    _feed(bridge, {**IDLE_WARMER, "temperature_c": 28.30})
    assert len(publisher.sent) == 2


def test_empty_payload_is_never_published() -> None:
    bridge, publisher = _bridge()
    _feed(bridge, {})
    assert publisher.sent == []


# The permitted commands as the `actions` event carries them, per device id.
IDLE_ACTIONS: dict[str, Any] = {
    "processAction": [],
    "programId": [],
    "targetTemperature": [],
    "startTime": [],
    "light": [],
    "powerOn": True,
    "powerOff": False,
    "deviceName": True,
}


class _FakeClient:
    """Plays the given events once, then keeps the stream open."""

    def __init__(self, events: list[tuple[str, Any]], levels: list[Any]) -> None:
        self._events = events
        self._levels = levels
        self.played = asyncio.Event()
        self.polled = asyncio.Event()

    async def fetch_devices(self) -> dict[str, Any]:
        return {}

    async def stream_events(self) -> AsyncIterator[tuple[str, Any]]:
        for event in self._events:
            yield event
        self.played.set()
        await asyncio.Event().wait()

    async def fetch_filling_levels(self) -> list[dict[str, Any]]:
        if not self._levels:
            self.polled.set()
            await asyncio.Event().wait()
        answer = self._levels.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return cast(list[dict[str, Any]], answer)


async def _run_until_idle(
    events: list[tuple[str, Any]], levels: list[Any]
) -> list[tuple[object, str, dict[str, Any]]]:
    client = _FakeClient(events, levels)
    publisher = _FakePublisher()
    bridge = MieleBridge(
        settings=Settings(filling_levels_poll_seconds=0.001),
        appliances=[ApplianceConfig(device_id="000105454657", name="geschirrspueler")],
        client=cast(MieleClient, client),
        publisher=cast(Publisher, publisher),
        metrics=Metrics(),
    )
    await bridge.start()
    async with asyncio.timeout(5):
        await client.played.wait()
        await client.polled.wait()
    await bridge.stop()
    return publisher.calls


async def test_actions_are_published_unchanged_and_only_on_change() -> None:
    startable = {**IDLE_ACTIONS, "processAction": [1], "powerOn": False, "powerOff": True}
    calls = await _run_until_idle(
        events=[
            ("actions", {"000105454657": IDLE_ACTIONS}),
            ("actions", {"000105454657": dict(IDLE_ACTIONS)}),
            ("actions", {"000105454657": startable, "000999999999": IDLE_ACTIONS}),
        ],
        levels=[],
    )
    assert calls == [
        (("geschirrspueler", "actions"), "miele.geschirrspueler.actions", IDLE_ACTIONS),
        (("geschirrspueler", "actions"), "miele.geschirrspueler.actions", startable),
    ]


async def test_filling_levels_survive_a_failed_poll_and_drop_absent_fields() -> None:
    """A poll loop that died on the first error would look like "no levels reported"."""
    calls = await _run_until_idle(
        events=[],
        levels=[
            RuntimeError("GET /devices/fillingLevels failed: HTTP 500"),
            [
                {
                    "deviceId": "000105454657",
                    "fillingLevels": {"saltFillingLevel": 40, "descalingCounter": None},
                },
            ],
        ],
    )
    assert calls == [
        (
            ("geschirrspueler", "filling_levels"),
            "miele.geschirrspueler.filling_levels",
            {"saltFillingLevel": 40},
        )
    ]


async def test_filling_levels_without_any_value_publish_nothing() -> None:
    calls = await _run_until_idle(
        events=[],
        levels=[[{"deviceId": "000105454657", "fillingLevels": {"saltFillingLevel": None}}]],
    )
    assert calls == []
