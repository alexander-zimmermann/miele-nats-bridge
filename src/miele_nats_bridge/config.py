"""Settings from env vars (pydantic-settings); appliances from YAML, secrets from files."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from nats_bridge_core import NatsSettings
from pydantic import BaseModel, ConfigDict, field_validator

# Miele moved third-party OAuth to Keycloak; the legacy api.mcs3.miele.com/thirdparty
# endpoints are announced for deactivation during 2026 and are not used here.
AUTH_URL = "https://auth.domestic.miele-iot.com/partner/realms/mcs/protocol/openid-connect/auth"
TOKEN_URL = "https://auth.domestic.miele-iot.com/partner/realms/mcs/protocol/openid-connect/token"
API_BASE = "https://api.mcs3.miele.com/v1"

# Read for the state, write for the commands.
SCOPES = "openid mcs_thirdparty_read mcs_thirdparty_write"


class ApplianceConfig(BaseModel):
    """One Miele appliance: cloud identity plus its NATS subject namespace."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    # Fabrication number from the API. Keyed on deviceId rather than deviceType
    # because a second appliance of the same type would make type-keying ambiguous.
    device_id: str
    # Stable slug used in NATS subjects (miele.<name>.state).
    name: str
    # Free-text, only for log lines; the API reports deviceName as empty.
    model: str = ""
    subject_prefix: str = "miele"
    # Group-address name prefix lares binds this appliance to; read by the
    # lares mapping generator, never by the bridge.
    ga_name: str = ""

    @field_validator("name", "subject_prefix")
    @classmethod
    def _single_token(cls, v: str) -> str:
        if "." in v or "/" in v or " " in v or not v:
            raise ValueError("must be a non-empty single token (no dots, slashes, spaces)")
        return v

    @property
    def state_subject(self) -> str:
        return f"{self.subject_prefix}.{self.name}.state"

    @property
    def eco_subject(self) -> str:
        return f"{self.subject_prefix}.{self.name}.eco"

    @property
    def actions_subject(self) -> str:
        return f"{self.subject_prefix}.{self.name}.actions"

    @property
    def filling_levels_subject(self) -> str:
        return f"{self.subject_prefix}.{self.name}.filling_levels"


class Settings(NatsSettings):
    # Appliances: non-secret mapping in a YAML file (ConfigMap).
    miele_appliances_file: Path = Path("/etc/miele-nats-bridge/appliances.yaml")

    # OAuth2 client credentials (Secret).
    miele_client_id_file: Path = Path("/etc/miele-nats-bridge/credentials/client-id")
    miele_client_secret_file: Path = Path("/etc/miele-nats-bridge/credentials/client-secret")
    # Refresh token from the SealedSecret: the start value when the persisted one
    # below is absent, and the way back in after a new consent round.
    miele_refresh_token_file: Path = Path("/etc/miele-nats-bridge/credentials/refresh-token")
    # Rotated refresh token, persisted on a PVC. Writing back into the
    # ArgoCD-managed Secret would conflict with GitOps ownership.
    miele_token_state_file: Path = Path("/var/lib/miele-nats-bridge/refresh-token")

    # Appliances whose commands are ignored, on the same PVC as the token.
    miele_lock_state_file: Path = Path("/var/lib/miele-nats-bridge/locks.json")

    api_base: str = API_BASE
    token_url: str = TOKEN_URL
    # The events endpoint ignores ?language=; only the Accept-Language header works.
    language: str = "de"

    # Refresh this many seconds before the access token actually expires.
    token_refresh_margin_seconds: float = 300.0
    # No periodic resync: the stream repeats the full state of every appliance
    # every few seconds, so a timed GET /devices would only burn rate limit.
    sse_backoff_initial_seconds: float = 5.0
    sse_backoff_max_seconds: float = 300.0
    # While consent has lapsed, how often to look for a new seed in the Secret.
    # A look is a file read; no token goes to Miele until the seed has changed.
    consent_recheck_seconds: float = 60.0
    # The stream does not carry filling levels, so they are polled.
    filling_levels_poll_seconds: float = 3600.0

    # A command older than this is dropped instead of sent late.
    command_max_age_seconds: float = 30.0

    # Smallest temperature movement worth a publish, in °C. Appliances report
    # 1/100 °C and drift continuously even while switched off. 0 disables it.
    temperature_min_delta_c: float = 0.5

    # NATS
    nats_subject_prefix: str = "miele"
    nats_stream_name: str = "MIELE"

    @field_validator(
        "token_refresh_margin_seconds",
        "sse_backoff_initial_seconds",
        "consent_recheck_seconds",
        "filling_levels_poll_seconds",
        "command_max_age_seconds",
    )
    @classmethod
    def _positive(cls, v: float) -> float:
        if v <= 0:
            raise ValueError("must be > 0 seconds")
        return v

    @field_validator("temperature_min_delta_c")
    @classmethod
    def _non_negative(cls, v: float) -> float:
        if v < 0:
            raise ValueError("must be >= 0 °C")
        return v

    @property
    def command_subject_filter(self) -> str:
        return f"{self.nats_subject_prefix}.*.command.*"

    def load_appliances(self) -> list[ApplianceConfig]:
        """Parse the appliances YAML; raises on an empty list or duplicate ids/names."""
        if not self.miele_appliances_file.exists():
            raise RuntimeError(f"MIELE_APPLIANCES_FILE {self.miele_appliances_file} does not exist")
        data: Any = yaml.safe_load(self.miele_appliances_file.read_text()) or {}
        if not isinstance(data, dict) or not isinstance(data.get("appliances"), list):
            raise RuntimeError(
                f"{self.miele_appliances_file} must contain a top-level 'appliances' list"
            )

        appliances: list[ApplianceConfig] = []
        for entry in data["appliances"]:
            if not isinstance(entry, dict):
                raise RuntimeError(
                    f"{self.miele_appliances_file}: each appliance must be a mapping"
                )
            appliances.append(
                ApplianceConfig(**{**entry, "subject_prefix": self.nats_subject_prefix})
            )
        if not appliances:
            raise RuntimeError(f"{self.miele_appliances_file} declares no appliances")

        for field in ("name", "device_id"):
            values = [getattr(a, field) for a in appliances]
            duplicates = sorted({v for v in values if values.count(v) > 1})
            if duplicates:
                raise RuntimeError(
                    f"duplicate {field} in {self.miele_appliances_file}: {duplicates}"
                )
        return appliances

    def read_client_id(self) -> str:
        return self._read_secret(self.miele_client_id_file, "MIELE_CLIENT_ID_FILE")

    def read_client_secret(self) -> str:
        return self._read_secret(self.miele_client_secret_file, "MIELE_CLIENT_SECRET_FILE")

    def read_refresh_token(self) -> str:
        """Prefer the rotated token on the PVC; fall back to the Secret's seed.

        After the first refresh the Secret's copy is stale, so the persisted
        file wins when present. The seed only matters again once Miele rejects
        the persisted token: see read_seed_refresh_token.
        """
        if self.miele_token_state_file.exists():
            token = self.miele_token_state_file.read_text().strip()
            if token:
                return token
        return self.read_seed_refresh_token()

    def read_seed_refresh_token(self) -> str:
        """The Secret's refresh token, read fresh on every call.

        The Secret is mounted as a directory, so a re-sealed token reaches this
        file without a pod restart.
        """
        return self._read_secret(self.miele_refresh_token_file, "MIELE_REFRESH_TOKEN_FILE")

    def write_refresh_token(self, token: str) -> None:
        self.miele_token_state_file.parent.mkdir(parents=True, exist_ok=True)
        # Write-then-rename so a crash mid-write cannot truncate the only good copy.
        tmp = self.miele_token_state_file.with_suffix(".tmp")
        tmp.write_text(token)
        tmp.chmod(0o600)
        tmp.replace(self.miele_token_state_file)

    @staticmethod
    def _read_secret(path: Path, env_name: str) -> str:
        if not path.exists():
            raise RuntimeError(f"{env_name} {path} does not exist")
        value = path.read_text().strip()
        if not value:
            raise RuntimeError(f"{env_name} {path} is empty")
        return value
