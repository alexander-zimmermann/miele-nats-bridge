"""Command path: what reaches Miele, what must not, and how it is counted."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
import respx
from nats.aio.msg import Msg
from nats_bridge_core import Publisher

from miele_nats_bridge.auth import TokenManager
from miele_nats_bridge.bridge import MieleBridge
from miele_nats_bridge.client import MieleClient
from miele_nats_bridge.commands import CommandHandler, parse_command
from miele_nats_bridge.config import API_BASE, ApplianceConfig, Settings
from miele_nats_bridge.metrics import Metrics

OVEN = ApplianceConfig(device_id="000100000001", name="backofen")
COFFEE = ApplianceConfig(device_id="000100000002", name="kaffeemaschine")

ALL_OFFERED: dict[str, Any] = {
    "processAction": [1, 2, 3],
    "light": [1, 2],
    "startTime": [[0, 0], [23, 59]],
    "powerOn": True,
    "powerOff": True,
}


def _iso(age_seconds: float = 0) -> str:
    return datetime.fromtimestamp(time.time() - age_seconds, UTC).isoformat()


def _payload(value: Any, **extra: Any) -> bytes:
    return json.dumps({"value": value, "ts": _iso(), **extra}).encode()


class _Tokens:
    async def access_token(self) -> str:
        return "access-1"


class _Publisher:
    def enqueue(self, *_: Any) -> bool:
        return True


class _Msg:
    def __init__(self, subject: str, data: bytes) -> None:
        self.subject = subject
        self.data = data


class _Kitchen:
    """The handler on a real bridge and client; only NATS, tokens and HTTP are fake."""

    def __init__(self, tmp_path: Path, tokens: Any = None) -> None:
        self.settings = Settings(miele_lock_state_file=tmp_path / "locks.json")
        self.metrics = Metrics()
        publisher = cast(Publisher, _Publisher())
        client = MieleClient(
            self.settings,
            self.metrics,
            cast(TokenManager, tokens or _Tokens()),
            httpx.AsyncClient(),
        )
        appliances = [OVEN, COFFEE]
        self.bridge = MieleBridge(self.settings, appliances, client, publisher, self.metrics)
        self.handler = CommandHandler(
            self.settings, appliances, self.bridge, client, publisher, self.metrics
        )

    def report(self, *, remote: bool = True, actions: dict[str, Any] = ALL_OFFERED) -> None:
        for appliance in (OVEN, COFFEE):
            state = {"status": {"value_raw": 2}, "remoteEnable": {"fullRemoteControl": remote}}
            self.bridge._handle_devices({appliance.device_id: {"state": state}})
            self.bridge._handle_actions({appliance.device_id: actions})

    async def send(self, subject: str, data: bytes) -> None:
        await self.handler.on_command(cast(Msg, _Msg(subject, data)))

    def count(self, outcome: str, function: str, device: str = "backofen") -> float | None:
        return self.metrics.registry.get_sample_value(
            "miele_commands_total", {"device": device, "function": function, "outcome": outcome}
        )


@pytest.fixture
def kitchen(tmp_path: Path) -> _Kitchen:
    kitchen = _Kitchen(tmp_path)
    kitchen.report()
    return kitchen


@pytest.fixture
def miele() -> Any:
    with respx.mock(assert_all_called=False) as router:
        router.put(url__startswith=API_BASE).respond(204)
        yield router


@pytest.mark.parametrize(
    ("function", "fields", "endpoint", "body"),
    [
        ("power", {"value": True}, "actions", {"powerOn": True}),
        ("power", {"value": False}, "actions", {"powerOff": True}),
        ("light", {"value": True}, "actions", {"light": 1}),
        ("light", {"value": False}, "actions", {"light": 2}),
        ("start", {"value": True}, "actions", {"processAction": 1}),
        ("stop", {"value": True}, "actions", {"processAction": 2}),
        ("pause", {"value": True}, "actions", {"processAction": 3}),
        ("start_time", {"value": 135}, "actions", {"startTime": [2, 15]}),
        ("program", {"value": 13}, "programs", {"programId": 13}),
        (
            "program",
            {"value": 13, "duration_minutes": 90, "temperature_c": 180},
            "programs",
            {"programId": 13, "duration": [1, 30], "temperature": 180},
        ),
    ],
)
async def test_command_reaches_miele_in_its_own_terms(
    kitchen: _Kitchen,
    miele: respx.MockRouter,
    function: str,
    fields: dict[str, Any],
    endpoint: str,
    body: dict[str, Any],
) -> None:
    await kitchen.send(f"miele.backofen.command.{function}", _payload(**fields))

    assert miele.calls.call_count == 1
    request = miele.calls.last.request
    assert str(request.url) == f"{API_BASE}/devices/{OVEN.device_id}/{endpoint}"
    assert json.loads(request.content) == body
    assert kitchen.count("ok", function) == 1


async def test_program_number_is_the_one_shown_on_the_bus(
    kitchen: _Kitchen, miele: respx.MockRouter
) -> None:
    """Programm-Status shows 2 for an espresso, so 2 has to order one."""
    await kitchen.send("miele.kaffeemaschine.command.program", _payload(2))
    assert json.loads(miele.calls.last.request.content) == {"programId": 24001}


@pytest.mark.parametrize(
    "data",
    [
        b"{nope",
        b"[true]",
        b'{"on": true}',
        b'{"value": true}',
        b'{"value": true, "ts": "2026-01-01T12:00:00"}',
    ],
)
async def test_malformed_payload_is_never_sent(
    kitchen: _Kitchen, miele: respx.MockRouter, data: bytes
) -> None:
    await kitchen.send("miele.backofen.command.start", data)
    assert miele.calls.call_count == 0
    assert kitchen.count("invalid", "unknown", "unknown") == 1


@pytest.mark.parametrize(
    ("function", "fields"),
    [
        ("start", {"value": False}),
        ("power", {"value": 1}),
        ("program", {"value": True}),
        ("program", {"value": 0}),
        ("program", {"value": 255}),
        ("program", {"value": 13.5}),
        ("program", {"value": float("inf")}),
        ("program", {"value": 13, "duration_minutes": 0}),
        ("program", {"value": 13, "temperature_c": 999}),
        ("start_time", {"value": 1440}),
        ("target_temperature", {"value": 180}),
    ],
)
async def test_nonsense_value_is_never_sent(
    kitchen: _Kitchen, miele: respx.MockRouter, function: str, fields: dict[str, Any]
) -> None:
    await kitchen.send(f"miele.backofen.command.{function}", _payload(**fields))
    assert miele.calls.call_count == 0
    assert kitchen.count("invalid", "unknown", "unknown") == 1


def test_subject_must_match_exactly() -> None:
    for subject in ("miele.backofen.start", "miele.backofen.state.start"):
        with pytest.raises(ValueError, match="malformed command subject"):
            parse_command(subject, _payload(True))


async def test_unknown_appliance_is_not_addressed(
    kitchen: _Kitchen, miele: respx.MockRouter
) -> None:
    await kitchen.send("miele.waschmaschine.command.start", _payload(True))
    assert miele.calls.call_count == 0
    assert kitchen.count("unknown_device", "start", "unknown") == 1


async def test_old_command_is_dropped(kitchen: _Kitchen, miele: respx.MockRouter) -> None:
    """After an outage the queued button presses must not start an oven."""
    await kitchen.send("miele.backofen.command.program", _payload(13, ts=_iso(age_seconds=31)))
    assert miele.calls.call_count == 0
    assert kitchen.count("expired", "program") == 1


async def test_command_that_ages_during_a_token_refresh_is_dropped(
    tmp_path: Path, miele: respx.MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    class SlowTokens:
        async def access_token(self) -> str:
            later = time.time() + 120
            monkeypatch.setattr("miele_nats_bridge.client.time.time", lambda: later)
            return "access-1"

    kitchen = _Kitchen(tmp_path, SlowTokens())
    kitchen.report()
    await kitchen.send("miele.backofen.command.start", _payload(True))
    assert miele.calls.call_count == 0
    assert kitchen.count("expired", "start") == 1


async def test_nothing_is_sent_before_the_appliance_has_reported(
    tmp_path: Path, miele: respx.MockRouter
) -> None:
    kitchen = _Kitchen(tmp_path)
    await kitchen.send("miele.backofen.command.power", _payload(True))
    assert miele.calls.call_count == 0
    assert kitchen.count("remote_off", "power") == 1


async def test_remote_control_off_blocks_every_command(
    kitchen: _Kitchen, miele: respx.MockRouter
) -> None:
    kitchen.report(remote=False)
    await kitchen.send("miele.backofen.command.power", _payload(True))
    await kitchen.send("miele.backofen.command.program", _payload(13))
    assert miele.calls.call_count == 0
    assert kitchen.count("remote_off", "power") == 1
    assert kitchen.count("remote_off", "program") == 1


@pytest.mark.parametrize(
    ("function", "value"),
    [("start", True), ("light", True), ("power", True), ("start_time", 60)],
)
async def test_action_miele_does_not_offer_is_not_sent(
    kitchen: _Kitchen, miele: respx.MockRouter, function: str, value: Any
) -> None:
    kitchen.report(
        actions={
            "processAction": [2],
            "light": [2],
            "startTime": [],
            "powerOn": False,
            "powerOff": True,
        }
    )
    await kitchen.send(f"miele.backofen.command.{function}", _payload(value))
    assert miele.calls.call_count == 0
    assert kitchen.count("not_offered", function) == 1


async def test_lock_blocks_one_appliance_and_survives_a_restart(
    tmp_path: Path, miele: respx.MockRouter
) -> None:
    before = _Kitchen(tmp_path)
    # No ts: a lock counts however old it is.
    await before.send("miele.backofen.command.lock", b'{"value": true}')

    after = _Kitchen(tmp_path)
    after.report()
    await after.send("miele.backofen.command.start", _payload(True))
    assert miele.calls.call_count == 0
    assert after.count("locked", "start") == 1

    await after.send("miele.kaffeemaschine.command.power", _payload(True))
    assert miele.calls.call_count == 1

    await after.send("miele.backofen.command.lock", b'{"value": false}')
    await after.send("miele.backofen.command.start", _payload(True))
    assert miele.calls.call_count == 2


async def test_refusal_is_counted_once_and_does_not_look_like_an_api_fault(
    kitchen: _Kitchen,
) -> None:
    """miele_api_errors_total pages; a refused button press must not."""
    with respx.mock:
        route = respx.put(url__startswith=API_BASE).respond(400, json={"message": "no"})
        await kitchen.send("miele.backofen.command.program", _payload(13))
    assert route.call_count == 1
    assert kitchen.count("rejected", "program") == 1
    assert (
        kitchen.metrics.registry.get_sample_value("miele_api_errors_total", {"reason": "http_400"})
        is None
    )


@pytest.mark.parametrize(
    "answer",
    [httpx.Response(500), httpx.Response(429), httpx.ReadTimeout("slow")],
)
async def test_failure_is_never_retried(kitchen: _Kitchen, answer: Any) -> None:
    """After a timeout the appliance may already be running; a second PUT is a second start."""
    with respx.mock:
        route = respx.put(url__startswith=API_BASE).mock(side_effect=[answer])
        await kitchen.send("miele.backofen.command.start", _payload(True))
    assert route.call_count == 1
    assert kitchen.count("error", "start") == 1
