"""The shipped knx.yaml names only fields the bridge actually publishes."""

from __future__ import annotations

from typing import Any

from nats_bridge_core import knx_descriptor
from test_normalize import IDLE_OVEN

from miele_nats_bridge.normalize import normalize_eco, normalize_state

# IDLE_OVEN with every KNX-relevant reading present
RUNNING: dict[str, Any] = {
    **IDLE_OVEN,
    "ProgramID": {"value_raw": 6, "value_localized": "Heißluft plus"},
    "programType": {"value_raw": 0, "value_localized": ""},
    "status": {"value_raw": 5, "value_localized": "In Betrieb"},
    "programPhase": {"value_raw": 3073, "value_localized": "Aufheizen"},
    "remainingTime": [1, 5],
    "temperature": [{"value_raw": 18030, "value_localized": 180.3, "unit": "Celsius"}],
    "targetTemperature": [{"value_raw": 20000, "value_localized": 200, "unit": "Celsius"}],
    "coreTemperature": [{"value_raw": 6200, "value_localized": 62.0, "unit": "Celsius"}],
    "coreTargetTemperature": [{"value_raw": 7000, "value_localized": 70, "unit": "Celsius"}],
    "signalInfo": True,
    "light": 1,
    "ecoFeedback": {
        "currentEnergyConsumption": {"unit": "kWh", "value": 0.7},
        "currentWaterConsumption": {"unit": "l", "value": 11.5},
        "energyForecast": 0.6,
        "waterForecast": 0.5,
    },
}

# The keys of GET /devices/fillingLevels, published as Miele sends them.
FILLING_LEVELS: dict[str, Any] = {
    "powerDiscFillingLevel": 50.0,
    "rinseAidFillingLevel": 40,
    "saltFillingLevel": 30,
    "descalingCounter": 2,
    "degreasingCounter": 1,
    "milkCleaningCounter": 4,
}


def test_every_descriptor_field_is_published() -> None:
    descriptor = knx_descriptor.load_package("miele_nats_bridge")
    payloads = {
        "state": normalize_state("backofen", RUNNING),
        "eco": normalize_eco(RUNNING),
        "filling_levels": FILLING_LEVELS,
    }

    assert descriptor.subjects.keys() == payloads.keys()
    missing = [
        f"{suffix}.{name}"
        for suffix, subject in descriptor.subjects.items()
        for name in subject.fields
        if name not in payloads[suffix]
    ]
    assert missing == []


def test_every_datapoint_name_is_used_once() -> None:
    """Two fields on one name would write two values to one address."""
    descriptor = knx_descriptor.load_package("miele_nats_bridge")
    names = [
        name
        for subject in descriptor.subjects.values()
        for field in subject.fields.values()
        for name in field.datapoints
    ]
    assert sorted(names) == sorted(set(names))
