"""OAuth2 token handling: refresh before expiry and persist the rotated refresh token.

Miele's Keycloak issues short-lived access tokens (one hour observed) against a
long-lived refresh token, and rotates the refresh token on every exchange. The
initial refresh token comes from the SealedSecret; every rotation afterwards is
written to a PVC, because writing back into an ArgoCD-managed Secret would
conflict with GitOps ownership.

When Miele rejects the persisted token, the Secret's token is the only other
candidate: after a new consent round it holds the fresh one. A rejected token is
never sent again, so a bridge waiting for consent sends Miele nothing.
"""

from __future__ import annotations

import asyncio
import logging
import time

import httpx

from .config import Settings
from .metrics import Metrics

logger = logging.getLogger(__name__)

_REFRESH_MAX_ATTEMPTS = 5
_REFRESH_BACKOFF_INITIAL = 5.0
_REFRESH_BACKOFF_MAX = 120.0


class ConsentRequiredError(RuntimeError):
    """Every known refresh token was rejected; a new consent round is required.

    Retrying the same tokens cannot fix this, so it is kept distinct from
    transient HTTP errors. Only a new seed in the Secret ends it.
    """


class TokenManager:
    def __init__(self, settings: Settings, metrics: Metrics, client: httpx.AsyncClient) -> None:
        self._settings = settings
        self._metrics = metrics
        self._client = client
        self._client_id = settings.read_client_id()
        self._client_secret = settings.read_client_secret()
        self._refresh_token = settings.read_refresh_token()
        # Tokens Miele answered with 400/401. A dead token does not come back.
        self._rejected: set[str] = set()
        self._access_token: str | None = None
        self._expires_at = 0.0
        self._lock = asyncio.Lock()

    async def access_token(self) -> str:
        """Return a valid access token, refreshing it when inside the margin."""
        async with self._lock:
            margin = self._settings.token_refresh_margin_seconds
            if self._access_token and time.time() < self._expires_at - margin:
                return self._access_token
            await self._refresh()
            assert self._access_token is not None
            return self._access_token

    async def _refresh(self) -> None:
        self._use_untried_token()
        backoff = _REFRESH_BACKOFF_INITIAL
        for attempt in range(1, _REFRESH_MAX_ATTEMPTS + 1):
            try:
                response = await self._client.post(
                    self._settings.token_url,
                    data={
                        "grant_type": "refresh_token",
                        "client_id": self._client_id,
                        "client_secret": self._client_secret,
                        "refresh_token": self._refresh_token,
                    },
                    headers={"Content-Type": "application/x-www-form-urlencoded"},
                )
            except httpx.HTTPError as exc:
                self._metrics.api_errors.labels(reason="token_transport").inc()
                logger.warning("token refresh transport error (attempt %d): %s", attempt, exc)
            else:
                if response.status_code == httpx.codes.OK:
                    self._store(response.json())
                    return
                if response.status_code in (
                    httpx.codes.BAD_REQUEST,
                    httpx.codes.UNAUTHORIZED,
                ):
                    # invalid_grant means the refresh token was revoked, expired or
                    # already superseded by a rotation we failed to persist.
                    self._metrics.api_errors.labels(reason="token_rejected").inc()
                    logger.warning(
                        "refresh token rejected (%d): %s",
                        response.status_code,
                        response.text[:200],
                    )
                    self._rejected.add(self._refresh_token)
                    # A different token is a new question, not a retry: no backoff.
                    self._use_untried_token()
                    continue
                self._metrics.api_errors.labels(reason="token_http").inc()
                logger.warning(
                    "token refresh failed with HTTP %d (attempt %d)",
                    response.status_code,
                    attempt,
                )

            if attempt < _REFRESH_MAX_ATTEMPTS:
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, _REFRESH_BACKOFF_MAX)

        raise RuntimeError(f"token refresh failed after {_REFRESH_MAX_ATTEMPTS} attempts")

    def _use_untried_token(self) -> None:
        """Switch to the Secret's token if the current one was rejected.

        Raises ConsentRequiredError when the Secret holds a rejected token as
        well. The Secret is read fresh each time, so a re-sealed token is picked
        up by the next call.
        """
        if self._refresh_token not in self._rejected:
            return
        seed = self._settings.read_seed_refresh_token()
        if seed in self._rejected:
            self._metrics.consent_required.set(1)
            raise ConsentRequiredError("Miele rejected every known refresh token")
        logger.info("trying the refresh token from the Secret")
        self._refresh_token = seed

    def _store(self, payload: dict[str, object]) -> None:
        access_token = payload.get("access_token")
        if not isinstance(access_token, str) or not access_token:
            raise RuntimeError("token response contained no access_token")

        expires_in = payload.get("expires_in")
        lifetime = float(expires_in) if isinstance(expires_in, int | float) else 3600.0
        self._access_token = access_token
        self._expires_at = time.time() + lifetime
        self._metrics.token_expiry.set(self._expires_at)
        self._metrics.consent_required.set(0)

        # Keycloak rotates the refresh token on every exchange. Persist it before
        # it is used, otherwise a crash here leaves only the superseded copy and
        # the next start needs a fresh consent.
        rotated = payload.get("refresh_token")
        if isinstance(rotated, str) and rotated and rotated != self._refresh_token:
            self._settings.write_refresh_token(rotated)
            self._refresh_token = rotated
            logger.info("refresh token rotated and persisted")

        logger.info("access token refreshed, valid for %.0fs", lifetime)
