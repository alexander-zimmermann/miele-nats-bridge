"""Normalize the Miele API dialect into flat scalar JSON for NATS consumers.

The knx-nats-bridge writer can only extract named scalar fields (no arrays, no
transforms), so every Miele quirk is resolved here:

- temperatures arrive as ``[{value_raw, value_localized, unit}, ...]`` arrays with
  **-32768 as the null sentinel**; the field is dropped rather than published as
  -327.68 °C, and ``value_localized`` is already in °C so no scaling is needed
- durations arrive as ``[hours, minutes]`` and become plain minutes (DPT 7.006)
- program and phase codes run far above the 0..255 of DPT 5.010 and are compacted
  to a stable index; the plain-text name travels alongside for archival
- ``signalFailure`` / ``signalInfo`` / ``signalDoor`` become named booleans
- ``remoteEnable.fullRemoteControl`` becomes ``remote_control``, which is the
  reason a command would be rejected and therefore worth showing in Basalte

Fields the appliance does not report are omitted entirely, so a consumer keeps
the last known value instead of seeing a null.
"""

from __future__ import annotations

from typing import Any

from .programs import clean_name, compact_phase, compact_program

# Miele reports "no value" for temperatures as -32768 rather than omitting the field.
TEMPERATURE_SENTINEL = -32768

# Physical floor: -327.68 °C is the sentinel divided by 100 and is equally impossible.
ABSOLUTE_ZERO_C = -273.15

# Published key -> Miele field for the four temperatures.
_TEMPERATURE_FIELDS: tuple[tuple[str, str], ...] = (
    ("temperature_c", "temperature"),
    ("target_temperature_c", "targetTemperature"),
    ("core_temperature_c", "coreTemperature"),
    ("core_target_temperature_c", "coreTargetTemperature"),
)

# Drifting analogue values: the bridge's change filter ignores movement below a
# threshold on these, everything else counts as changed on any difference.
TEMPERATURE_KEYS = frozenset(key for key, _ in _TEMPERATURE_FIELDS)

# DPT 16.001 carries exactly 14 bytes, and Latin-1 spends one byte per character,
# so the character count is the budget. Miele's own wording overruns it in places;
# those names get a short form, everything else travels unchanged.
KNX_TEXT_MAX = 14
TEXT_SHORT: dict[str, str] = {
    # status
    "Programm gewählt": "Progr. gewählt",
    "nicht verbunden": "Getrennt",
    # programs
    "Essgeschirr wärmen": "Essgeschirr",
    "Latte macchiato": "Latte macch.",
    "Niedertemperatur garen": "Niedertemp.",
    "Niedertemperaturgaren": "Niedertemp.",
    "Ober-/ Unterhitze": "Ober-/Unterh.",
    "Speisen warmhalten": "Speisen warm",
    # phases
    "Energiesparphase": "Energiesparen",
    "Vorgang beendet": "Beendet",
}

# What a text shows while there is nothing to name. Published rather than
# omitted: the display would otherwise keep the last programme forever.
NO_TEXT = "-"

# status: 1 = off, 255 = not connected. Everything else is an appliance that is on.
_STATUS_OFF = 1
_STATUS_NOT_CONNECTED = 255

# programType as Home Assistant's Miele integration names it, for the events
# that carry no text of their own.
PROGRAM_TYPE_TEXT: dict[int, str] = {
    0: "Normal",
    1: "Eigenes",
    2: "Automatik",
    3: "Automatik",
    4: "Wartung",
}

# light: 1 = on, 2 = off. Any other value is left to the raw field alone.
_LIGHT_ON = 1
_LIGHT_OFF = 2


def _first(values: Any) -> dict[str, Any] | None:
    """First element of a Miele value array, or None when absent/empty."""
    if isinstance(values, list) and values and isinstance(values[0], dict):
        return values[0]
    return None


def _celsius(values: Any) -> float | None:
    """Read a temperature array's first entry, dropping the -32768 sentinel.

    Checking ``value_raw`` alone is not enough: the core-temperature fields
    deliver the sentinel through ``value_localized`` instead, which is how
    -32768 reached the archive on every single row of four appliances. The
    check therefore runs on the value about to be returned, and rejects
    anything below absolute zero — no reading can be colder than that, whatever
    encoding it arrives in.
    """
    entry = _first(values)
    if entry is None:
        return None
    raw = entry.get("value_raw")
    if raw is None or raw == TEMPERATURE_SENTINEL:
        return None
    localized = entry.get("value_localized")
    if isinstance(localized, int | float):
        celsius = float(localized)
    else:
        # Fall back to the raw 1/100 °C encoding when the API omits the localized form.
        celsius = round(float(raw) / 100.0, 2)
    if celsius == TEMPERATURE_SENTINEL or celsius < ABSOLUTE_ZERO_C:
        return None
    return celsius


def _minutes(value: Any) -> int | None:
    """Convert a Miele ``[hours, minutes]`` pair to minutes; [] means unavailable."""
    if not isinstance(value, list) or len(value) != 2:
        return None
    hours, minutes = value
    if not isinstance(hours, int) or not isinstance(minutes, int):
        return None
    return hours * 60 + minutes


def _raw(field: Any) -> int | None:
    if isinstance(field, dict):
        raw = field.get("value_raw")
        if isinstance(raw, int):
            return raw
    return None


def _localized(field: Any) -> str | None:
    if isinstance(field, dict):
        value = field.get("value_localized")
        if isinstance(value, str) and value:
            return clean_name(value)
    return None


def _knx_text(name: str) -> str:
    """Fit a name into the 14 Latin-1 characters DPT 16.001 allows."""
    text = TEXT_SHORT.get(name, name).encode("latin-1", "replace").decode("latin-1")
    if len(text) <= KNX_TEXT_MAX:
        return text
    # A name nobody has shortened yet: cut rather than drop, so the display
    # shows something recognisable and the missing short form is obvious.
    return text[:KNX_TEXT_MAX].rstrip()


def _code_text(raw: int, name: str | None) -> str:
    """Display text of a code: its name, its number, or a dash for "none"."""
    if name:
        return _knx_text(name)
    # Some codes carry no plain text at all (the coffee system's status 147).
    # Naming them ourselves would be a guess, so the display says which code it is.
    return f"Code {raw}" if raw else NO_TEXT


def normalize_state(slug: str, state: dict[str, Any]) -> dict[str, Any]:
    """Flat appliance-state payload for ``miele.<slug>.state``."""
    out: dict[str, Any] = {}

    # status fits DPT 5.010 unchanged (1 = off ... 146), so it is published raw.
    status = _raw(state.get("status"))
    if status is not None:
        out["status"] = status
        # Unknown while disconnected, so the last known value stays.
        if status != _STATUS_NOT_CONNECTED:
            out["power"] = status != _STATUS_OFF
    status_name = _localized(state.get("status"))
    if status_name:
        out["status_name"] = status_name
        out["status_text"] = _knx_text(status_name)
    elif status is not None:
        out["status_text"] = _code_text(status, None)

    # Program and phase: compact index and short text for KNX, raw id and name
    # for archival.
    program_raw = _raw(state.get("ProgramID"))
    if program_raw is not None:
        out["program_id"] = program_raw
        out["program"] = compact_program(slug, program_raw)
    program_name = _localized(state.get("ProgramID"))
    if program_name:
        out["program_name"] = program_name
    if program_raw is not None:
        out["program_text"] = _code_text(program_raw, program_name)

    type_raw = _raw(state.get("programType"))
    if type_raw is not None:
        out["program_type"] = type_raw
        type_name = _localized(state.get("programType")) or PROGRAM_TYPE_TEXT.get(type_raw)
        # 0 is both "normal programme" and "no programme at all".
        out["program_type_text"] = (
            _code_text(type_raw, type_name) if program_raw or type_raw else NO_TEXT
        )

    phase_raw = _raw(state.get("programPhase"))
    if phase_raw is not None:
        out["phase_id"] = phase_raw
        out["phase"] = compact_phase(slug, phase_raw)
    phase_name = _localized(state.get("programPhase"))
    if phase_name:
        out["phase_name"] = phase_name
    if phase_raw is not None:
        out["phase_text"] = _code_text(phase_raw, phase_name)

    for key, source in (
        ("remaining_minutes", "remainingTime"),
        ("start_minutes", "startTime"),
        ("elapsed_minutes", "elapsedTime"),
    ):
        minutes = _minutes(state.get(source))
        if minutes is not None:
            out[key] = minutes

    for key, source in _TEMPERATURE_FIELDS:
        celsius = _celsius(state.get(source))
        if celsius is not None:
            out[key] = celsius

    for key, source in (
        ("failure", "signalFailure"),
        ("info", "signalInfo"),
        ("door_open", "signalDoor"),
    ):
        value = state.get(source)
        if isinstance(value, bool):
            out[key] = value

    remote = state.get("remoteEnable")
    if isinstance(remote, dict):
        for key, source in (
            ("remote_control", "fullRemoteControl"),
            ("mobile_start", "mobileStart"),
            ("smart_grid", "smartGrid"),
        ):
            value = remote.get(source)
            if isinstance(value, bool):
                out[key] = value

    light = state.get("light")
    if isinstance(light, int):
        out["light_raw"] = light
        if light in (_LIGHT_ON, _LIGHT_OFF):
            out["light"] = light == _LIGHT_ON

    return out


def normalize_eco(state: dict[str, Any]) -> dict[str, Any]:
    """Flat ecoFeedback payload for ``miele.<slug>.eco``; empty while idle.

    The API reports null outside a running or just-finished programme, which is a
    normal state rather than an error — the caller skips publishing an empty dict.
    """
    eco = state.get("ecoFeedback")
    if not isinstance(eco, dict):
        return {}

    out: dict[str, Any] = {}
    for key, source in (
        ("energy_kwh", "currentEnergyConsumption"),
        ("water_l", "currentWaterConsumption"),
    ):
        entry = eco.get(source)
        if isinstance(entry, dict):
            value = entry.get("value")
            if isinstance(value, int | float):
                out[key] = float(value)
            unit = entry.get("unit")
            if isinstance(unit, str) and unit:
                out[f"{key}_unit"] = unit
    # DPT 13.010 counts whole Wh.
    if out.get("energy_kwh_unit") == "kWh" and "energy_kwh" in out:
        out["energy_wh"] = round(out["energy_kwh"] * 1000)

    for key, source in (
        ("energy_forecast", "energyForecast"),
        ("water_forecast", "waterForecast"),
    ):
        value = eco.get(source)
        if isinstance(value, int | float):
            out[key] = float(value)
            # Miele estimates 0..1, DPT 5.001 takes per cent.
            out[f"{key}_pct"] = round(value * 100)

    return out
