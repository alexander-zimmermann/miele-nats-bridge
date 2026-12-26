"""Command subscription: miele.<slug>.command.<function> {"value": ...} -> Miele cloud.

A command is sent once or not at all. It is never retried and never held back for
later: an oven that starts minutes after the button was pressed is worse than one
that does not start. Hence ``ts``, the time of the button press, on every command
except ``lock``.

Miele judges the rest itself (MobileStart, the parameters a programme needs) and
answers 400 to what it refuses. The checks here only cover what is known beforehand,
so the log says why nothing happened.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from nats.aio.msg import Msg
from nats_bridge_core import Publisher
from opentelemetry import trace

from .bridge import MieleBridge
from .client import CommandExpiredError, CommandRejectedError, MieleClient
from .config import ApplianceConfig, Settings
from .metrics import Metrics
from .programs import expand_program

logger = logging.getLogger(__name__)

_PROCESS_ACTION = {"start": 1, "stop": 2, "pause": 3}
_SWITCHES = frozenset({"lock", "power", "light"})
_NUMBERS = frozenset({"program", "start_time"})
COMMAND_FUNCTIONS = _SWITCHES | _NUMBERS | _PROCESS_ACTION.keys()

_MINUTES_PER_DAY = 24 * 60
# Keeps nonsense off the wire; the range a programme accepts is Miele's to judge.
_TEMPERATURE_MAX_C = 300


@dataclass(frozen=True)
class Command:
    device: str
    function: str
    value: bool | int
    # Unix time of the button press; None only for lock.
    ts: float | None = None
    duration_minutes: int | None = None
    temperature_c: int | None = None


def split_subject(subject: str) -> tuple[str, str]:
    """Split miele.<slug>.command.<function> into (slug, function)."""
    parts = subject.split(".")
    if len(parts) != 4 or parts[2] != "command":
        raise ValueError(f"malformed command subject {subject!r}")
    return parts[1], parts[3]


def _integer(name: str, value: Any, low: int, high: int) -> int:
    # Bools rejected: True would silently become 1, a valid programme.
    if isinstance(value, bool) or not isinstance(value, int | float) or not value.is_integer():
        raise ValueError(f"{name} must be a whole number, got {value!r}")
    if not low <= value <= high:
        raise ValueError(f"{name} must be {low}..{high}, got {value}")
    return int(value)


def _timestamp(value: Any) -> float:
    if not isinstance(value, str):
        raise ValueError('payload needs "ts", the time of the button press')
    moment = datetime.fromisoformat(value)
    if moment.tzinfo is None:
        raise ValueError(f"ts must carry a time zone, got {value!r}")
    return moment.timestamp()


def parse_command(subject: str, data: bytes) -> Command:
    """Validate subject and payload; raises ValueError on anything unexpected."""
    device, function = split_subject(subject)
    if function not in COMMAND_FUNCTIONS:
        raise ValueError(f"unknown command function {function!r}")

    payload = json.loads(data)
    if not isinstance(payload, dict) or "value" not in payload:
        raise ValueError('payload must be an object with a "value" field')
    value = payload["value"]

    if function == "program":
        duration, temperature = payload.get("duration_minutes"), payload.get("temperature_c")
        return Command(
            device,
            function,
            _integer("program", value, 1, 254),
            _timestamp(payload.get("ts")),
            None
            if duration is None
            else _integer("duration_minutes", duration, 1, _MINUTES_PER_DAY - 1),
            None
            if temperature is None
            else _integer("temperature_c", temperature, 1, _TEMPERATURE_MAX_C),
        )
    if function == "start_time":
        minutes = _integer("start_time", value, 0, _MINUTES_PER_DAY - 1)
        return Command(device, function, minutes, _timestamp(payload.get("ts")))

    if not isinstance(value, bool):
        raise ValueError(f"{function} must be a boolean, got {value!r}")
    if function == "lock":
        # No age limit: the last lock state is the valid one, however old it is.
        return Command(device, function, value)
    if function in _PROCESS_ACTION and not value:
        raise ValueError(f"{function} is a trigger and only takes true")
    return Command(device, function, value, _timestamp(payload.get("ts")))


def build_request(command: Command) -> tuple[str, dict[str, Any]]:
    """The Miele endpoint below /devices/{id} and the body for one command."""
    value = command.value
    if command.function == "program":
        body: dict[str, Any] = {"programId": expand_program(command.device, value)}
        if command.duration_minutes is not None:
            body["duration"] = list(divmod(command.duration_minutes, 60))
        if command.temperature_c is not None:
            body["temperature"] = command.temperature_c
        return "programs", body
    if command.function == "power":
        return "actions", {"powerOn" if value else "powerOff": True}
    if command.function == "light":
        return "actions", {"light": 1 if value else 2}
    if command.function == "start_time":
        return "actions", {"startTime": list(divmod(value, 60))}
    return "actions", {"processAction": _PROCESS_ACTION[command.function]}


def is_offered(body: dict[str, Any], actions: dict[str, Any]) -> bool:
    """Whether Miele's last ``actions`` event lists this action.

    A start time is only checked for being settable at all; the permitted range
    is left to Miele.
    """
    ((key, value),) = body.items()
    permitted = actions.get(key)
    if key == "startTime":
        return bool(permitted)
    if isinstance(permitted, list):
        return value in permitted
    return permitted is True


class Locks:
    """Which appliances ignore commands, kept on the volume.

    The address is written when someone flips the switch, which may be weeks ago.
    A lock that only lived in memory would be gone after the next restart.
    """

    def __init__(self, path: Path) -> None:
        self._path = path
        self._locked: set[str] = set(json.loads(path.read_text())) if path.exists() else set()

    def __contains__(self, device: str) -> bool:
        return device in self._locked

    def set(self, device: str, locked: bool) -> None:
        if locked:
            self._locked.add(device)
        else:
            self._locked.discard(device)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        # Write-then-rename so a crash mid-write cannot leave half a file.
        tmp = self._path.with_suffix(".tmp")
        tmp.write_text(json.dumps(sorted(self._locked)))
        tmp.replace(self._path)


class CommandHandler:
    """One wildcard subscription for every appliance; routes by the subject's slug."""

    def __init__(
        self,
        settings: Settings,
        appliances: list[ApplianceConfig],
        bridge: MieleBridge,
        client: MieleClient,
        publisher: Publisher,
        metrics: Metrics,
    ) -> None:
        self._settings = settings
        self._device_ids = {a.name: a.device_id for a in appliances}
        self._bridge = bridge
        self._client = client
        self._publisher = publisher
        self._metrics = metrics
        self._locks = Locks(settings.miele_lock_state_file)

    async def start(self) -> None:
        await self._publisher.subscribe_core(self._settings.command_subject_filter, self.on_command)

    async def on_command(self, msg: Msg) -> None:
        try:
            command = parse_command(msg.subject, msg.data)
        except ValueError as exc:
            self._count("unknown", "unknown", "invalid")
            logger.warning("invalid command on %s: %s", msg.subject, exc)
            return

        device, function = command.device, command.function
        if device not in self._device_ids:
            self._count("unknown", function, "unknown_device")
            logger.warning("command for unknown appliance on %s", msg.subject)
            return

        try:
            outcome, detail = await self._execute(command)
        except Exception as exc:
            # After a timeout the appliance may have acted; its next state shows it.
            outcome, detail = "error", f"{type(exc).__name__}: {exc}"

        self._count(device, function, outcome)
        logger.log(
            logging.INFO if outcome in ("ok", "locked") else logging.WARNING,
            "[%s] command %s=%r: %s%s",
            device,
            function,
            command.value,
            outcome,
            f" ({detail})" if detail else "",
        )

    async def _execute(self, command: Command) -> tuple[str, str]:
        """Check and send one command; returns the outcome and what to log with it."""
        device = command.device
        if command.function == "lock":
            self._locks.set(device, bool(command.value))
            return "ok", ""
        if device in self._locks:
            return "locked", ""

        endpoint, body = build_request(command)
        state = self._bridge.last_payload(device, "state")
        if state.get("remote_control") is not True:
            return "remote_off", "the appliance does not permit remote control"
        # Programmes are not part of the actions event.
        if endpoint == "actions" and not is_offered(
            body, self._bridge.last_payload(device, "actions")
        ):
            return "not_offered", f"{body} is not permitted in status {state.get('status_text')!r}"

        assert command.ts is not None
        try:
            await self._client.send_command(
                self._device_ids[device],
                endpoint,
                body,
                not_after=command.ts + self._settings.command_max_age_seconds,
            )
        except CommandExpiredError as exc:
            return "expired", str(exc)
        except CommandRejectedError as exc:
            return "rejected", f"{exc}; mobile_start={state.get('mobile_start')}"
        return "ok", ""

    def _count(self, device: str, function: str, outcome: str) -> None:
        self._metrics.commands.labels(device=device, function=function, outcome=outcome).inc()
        # The same labels on the command span, so a trace shows what became of it.
        trace.get_current_span().set_attributes(
            {"command.device": device, "command.function": function, "command.outcome": outcome}
        )
