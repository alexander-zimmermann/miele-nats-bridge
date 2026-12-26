# miele-nats-bridge

Bridges Miele kitchen appliances from the Miele 3rd Party Cloud API to NATS JetStream,
so appliance state can be mirrored onto KNX group addresses and archived in TimescaleDB, and
takes commands the other way.

```
Miele Cloud (SSE) --> miele-nats-bridge --> miele.<slug>.state
                                        |-> miele.<slug>.eco
                                        |-> miele.<slug>.actions
Miele Cloud (hourly GET) --> miele-nats-bridge --> miele.<slug>.filling_levels
Miele Cloud (PUT) <-- miele-nats-bridge <-- miele.<slug>.command.<function>
```

Miele exposes no local API for the current Wi-Fi appliance generation, so this bridge is
a deliberate exception to an otherwise LAN-local smart-home stack: appliance state goes
stale while the WAN link is down, and nothing safety-relevant may depend on it.

## Subjects

| Subject | Contents |
| --- | --- |
| `miele.<slug>.state` | on/off, status, program, phase, durations, temperatures, signals, light, remote enable |
| `miele.<slug>.eco` | `ecoFeedback` energy and water per programme run, and Miele's forecasts |
| `miele.<slug>.actions` | the commands Miele accepts for the appliance right now, as sent |
| `miele.<slug>.filling_levels` | consumables and maintenance counters, polled, as sent |

`actions` and `filling_levels` keep Miele's own field names and values. `actions` is
advisory, an offered command can still be rejected.

The payloads of `state` and `eco` are flat named scalars. Fields the appliance does not
report are omitted rather than published as null, so a consumer keeps the last known value.

The cloud repeats the full state of every appliance every few seconds; the bridge
publishes only when a normalized payload actually changed.

**Temperatures need a threshold on top of that.** They are reported in 1/100 °C and drift
continuously even while the appliance is switched off — an idle Tellerwärmer sliding from
28.31 to 28.20 °C over four minutes counts as eleven changes. A temperature therefore has
to move by `TEMPERATURE_MIN_DELTA_C` (default 0.5) before it alone triggers a publish; any
other field still publishes on any difference. The comparison runs against the last
*published* payload, so slow drift crosses the threshold eventually rather than creeping
past it in sub-threshold steps.

## Normalization

The Miele dialect is resolved here so downstream consumers see scalars only:

- **-32768 is the null sentinel** for temperatures, not an omitted field. It is dropped
  instead of being published as -327.68 °C.
- `value_localized` is already in °C, so no 1/100 scaling is applied.
- `remainingTime` / `startTime` / `elapsedTime` arrive as `[hours, minutes]` and become
  plain minutes.
- Program and phase codes are fitted into DPT 5.010 by one subtrahend per appliance. Most
  blocks already fit (dishwasher 1..44, ovens 6..75) and pass through unchanged, so the bus
  value matches Miele's own documentation; only the coffee system's 24000..24050 and the
  phase blocks are shifted. The raw code and plain-text name are published unshifted. See
  `programs.py`.
- Program names contain non-breaking spaces, which are normalized to plain spaces.
- `status_text`, `program_text`, `phase_text` and `program_type_text` carry the words for a
  KNX DPT 16.001 group address, which holds exactly 14 bytes of Latin-1. Names that overrun
  it have a short form in `TEXT_SHORT`, any other is cut. A code with no plain text at all
  becomes `Code <n>` rather than an invented word, and "nothing running" is a `-`, so the
  display does not keep the last programme. The untruncated `*_name` still travels alongside
  for the archive.
- `power` is false for status 1 (off) and true for every other one. It is omitted while the
  appliance is disconnected, because Miele does not know then.
- `ecoFeedback` arrives in kWh and as 0..1 forecasts. `energy_wh` and `*_forecast_pct` carry
  the same values in the units of DPT 13.010 and 5.001.

## Commands

`miele.<slug>.command.<function>` on core NATS, one JSON object per command:

```json
{"value": 13, "ts": "2026-01-01T12:00:00Z", "duration_minutes": 60, "temperature_c": 180}
```

| Function | `value` | Sent to Miele |
| --- | --- | --- |
| `lock` | bool | nothing: while true, the bridge ignores every other command for the appliance |
| `power` | bool | `powerOn` / `powerOff` |
| `light` | bool | `light` 1 / 2 |
| `start`, `stop`, `pause` | `true` | `processAction` 1 / 2 / 3 |
| `start_time` | minutes | `startTime` as `[hours, minutes]` |
| `program` | number as in `program` of `state` | `PUT /programs`: selects the programme and starts it |

`duration_minutes` and `temperature_c` are optional and only read by `program`.

A command is sent once or not at all:

- **`ts` is required** on everything but `lock`: the time the button was pressed. A command
  older than `COMMAND_MAX_AGE_SECONDS` is dropped, so nothing starts late after an outage.
- **No retry.** After a timeout the appliance may already be running.
- **Checked before sending:** the lock, `remote_control`, and for everything but `program`
  whether the last `actions` event offers it. The rest is Miele's to judge, such as
  MobileStart or the parameters a programme needs; a refusal comes back as HTTP 400.
- **The lock survives a restart**, in a file next to the refresh token. The appliance itself
  is not locked and can still be operated by hand.

Every command ends in one log line and in `miele_commands_total` with its `outcome`: `ok`,
`locked`, `remote_off`, `not_offered`, `expired`, `rejected` (Miele said no), `error`
(timeout, rate limit, server error), `invalid` or `unknown_device`. `ok` means Miele accepted
the command; what the appliance did with it arrives in `state`.

## KNX descriptor

`knx.yaml` at the package root declares which fields of `state`, `eco` and `filling_levels`
are meant for the bus, under which datapoint name, with which DPT and writer behaviour — the
format `nats-bridge-core` defines. lares binds each appliance to its group-address name prefix
and generates the writer rules from both; the descriptor itself knows no appliances and no
addresses. A datapoint the catalog does not have for an appliance is left out there. A test
loads the descriptor through the core loader and fails on any field the payloads do not carry.

## Configuration

Appliances come from a YAML file (ConfigMap), credentials from files (Secret):

```yaml
appliances:
  - device_id: "000105454657"
    name: geschirrspueler
    model: G7560
    ga_name: Haushaltstechnik.Geschirrspüler # optional, read by lares only
```

`ga_name` is the group-address name prefix lares binds the appliance to (see
[KNX descriptor](#knx-descriptor)); the bridge accepts it and ignores it.

| Env var | Default | Purpose |
| --- | --- | --- |
| `MIELE_APPLIANCES_FILE` | `/etc/miele-nats-bridge/appliances.yaml` | appliance mapping |
| `MIELE_CLIENT_ID_FILE` | `.../credentials/client-id` | OAuth2 client id |
| `MIELE_CLIENT_SECRET_FILE` | `.../credentials/client-secret` | OAuth2 client secret |
| `MIELE_REFRESH_TOKEN_FILE` | `.../credentials/refresh-token` | initial refresh token |
| `MIELE_TOKEN_STATE_FILE` | `/var/lib/miele-nats-bridge/refresh-token` | rotated token (PVC) |
| `TEMPERATURE_MIN_DELTA_C` | `0.5` | temperature drift worth a publish; `0` disables |
| `MIELE_LOCK_STATE_FILE` | `/var/lib/miele-nats-bridge/locks.json` | locked appliances (PVC) |
| `COMMAND_MAX_AGE_SECONDS` | `30` | older commands are dropped |
| `CONSENT_RECHECK_SECONDS` | `60` | while consent has lapsed, how often to reread the Secret |
| `FILLING_LEVELS_POLL_SECONDS` | `3600` | how often to query the filling levels |
| `NATS_SERVERS` | `nats://localhost:4222` | NATS endpoints |
| `NATS_STREAM_NAME` | `MIELE` | JetStream stream to verify at startup |
| `METRICS_PORT` | `9090` | `/metrics` and `/healthz` |
| `TRACING_ENDPOINT` | unset | OTLP/HTTP collector base URL (`http://host:4318`); unset keeps tracing off |
| `TRACING_SAMPLING_RATIO` | `0.1` | root sampling ratio; keep it equal to the connect tracer |

### Token handling

Miele's Keycloak issues short-lived access tokens (one hour observed) and **rotates the
refresh token on every exchange**. The SealedSecret supplies only the initial refresh
token; every rotation is persisted to the PVC, which then takes precedence. Writing back
into the ArgoCD-managed Secret was rejected — it conflicts with GitOps ownership.

When Miele rejects the persisted token (`400 invalid_grant`), the bridge tries the
Secret's token once. If that one is rejected as well, consent has lapsed: the bridge stays
up, sets `miele_consent_required 1` and `miele_connected 0`, and every
`CONSENT_RECHECK_SECONDS` reads the Secret again. A rejected token is never sent again, so
the wait costs Miele no requests. Exiting instead would only restart-loop the pod and page
as a dead pod.

To recover: run the bootstrap below, re-seal the new refresh token into the Secret and let
it sync. The Secret is mounted as a directory, so the new token reaches the running pod
within a couple of minutes. The bridge then sends it, persists the rotation over the dead
token on the PVC, and resumes. No restart, and nothing to delete on the PVC.

## Bootstrap

```
uv run miele-cloud-auth --client-id <id> \
    --refresh-token-out refresh-token \
    --devices-out devices.json
```

Requests `openid mcs_thirdparty_read mcs_thirdparty_write` in one consent round, so the
command direction needs no second consent. All appliances must be approved at consent
time.

`--programs-out-dir` additionally dumps `GET /devices/{id}/programs` per appliance. This is
**not part of the normal bootstrap**: the endpoint is only answered while an appliance is
switched on, and it is not reliably free of side effects — an appliance was observed
switching itself on and starting a cycle in response. Treat it as a read that can touch the
hardware: pass it deliberately, with the appliances already on, never as routine.

The `http://localhost:8080/callback` redirect URI is accepted by Miele's Keycloak as-is;
no registration of the URI is required. Safari's HTTPS-Only mode blocks the callback
though — use another browser, or pass `--manual` and paste the redirected URL back in.

## Metrics

`miele_connected`, `miele_consent_required`, `miele_token_expiry_timestamp_seconds`,
`miele_events_total`, `miele_api_errors_total`, `miele_resyncs_total`,
`miele_messages_published_total`, `miele_publish_errors_total`, `miele_commands_total`,
`nats_connected`.

Liveness deliberately excludes cloud reachability: a Miele outage sets `miele_connected 0`
and a lapsed consent `miele_consent_required 1`, instead of restart-looping the pod.

## Development

```
uv sync --extra dev
uv run ruff check .
uv run mypy src
uv run pytest -q
```
