# EcoFlow Delta Monitor - Project Context

## Project Identity & Scope

**Project**: `ecoflow-delta-monitor` — READ-ONLY telemetry collector for EcoFlow DELTA 3 Plus.
- Repo directory: `ecoflow-controller` (NOT a controller—intentional non-goal)
- **Hard constraint**: NO control commands, NO state changes (no setAcOutput, setChargeLimit, etc.)
- v1 scope: strictly read-only telemetry. No web UI, no HTTP server, no HA/ioBroker, no multi-account, no dashboard.
- Only add control/write features with explicit user approval.

## Technology Stack

- **Language**: Python 3.12+ (3.13 pinned via .tool-versions)
- **Package manager**: `uv` (NOT pip/poetry); auto-uses .venv
- **CLI framework**: typer + rich
- **HTTP**: httpx
- **Config**: pydantic / pydantic-settings + .env
- **MQTT**: aiomqtt
- **Data serialization**: protobuf (proto/ contains .proto schemas + generated _pb2.py)
- **Dev tools**: pytest, pytest-cov, ruff, pyright, grpcio-tools

## Invocation & Entry Points

All commands run via: `uv run ecoflow ...`
- Entry point: `ecoflow` → `ecoflow_delta.cli:app` (typer app)
- Commands: `devices`, `status`, `capture-raw`, `mqtt-status`
- `uv run` auto-activates .venv—do NOT manually activate

## Architecture

**Source layout**: `src/ecoflow_delta/`
- `cli.py` — typer commands
- `client.py` + `signing.py` — REST client + HMAC-SHA256 request signing
- `json_request.py` — JSON quota path construction
- `mqtt_client.py` / `mqtt_auth.py` / `mqtt_decode.py` — MQTT broker connection, consumer auth, envelope decode
- `models.py` — field normalization & candidate JSON paths
- `store.py` — SQLite persistence
- `proto/` — protobuf schemas & generated decoders (Envelope, Delta3Plus)
- `tests/` — pytest suite

## Credentials & Platforms

- **Required**: EcoFlow developer account with accessKey/secretKey (HMAC-signed requests)
- **Secret key**: shown only once; store securely in .env (copy from .env.example)
- **Global platform**: developer.ecoflow.com
- **EU platform**: developer-eu.ecoflow.com
- **Device pairing**: must be paired to same account as credentials

## Critical Domain Constraint

**DELTA 3 Plus REST "quota all" endpoint is BLOCKED by EcoFlow**
- Live telemetry **must** come via consumer-app MQTT broker (mqtt-status command)
- This is why MQTT is the active development area
- REST client is read-only for device discovery only

## Normalized Metrics

Standard telemetry fields (when available):
- Battery % (soc)
- Input watts (solar, grid)
- Output watts (AC, DC)
- AC/DC output enabled state

**When normalized field shows n/a**: inspect saved sample in `samples/` and update candidate paths in `src/ecoflow_delta/models.py`

## Current Development

**Active branch**: `wakeup-investigation`
**Recent focus** (MQTT enhancements):
- Self-echo handling on /get and /set topics
- --quiet flag for silent operation
- JSON latestQuotas path + tolwi MQTT param alignment (D361 device)
- IoT Open wake-probe experiments (wake idle device to force telemetry publish)
- Periodic re-publish + experimental re-auth
- Sharper diagnostics and debug output

## Key Patterns & Decisions

1. **Protocol choice**: MQTT over REST for live data—architectural necessity due to blocked endpoints
2. **Normalization**: candidate paths in models.py; update when new device variants show different field paths
3. **Authentication**: HMAC-SHA256 per EcoFlow spec; keys never logged
4. **Testing**: pytest with coverage targets; use samples/ directory for device-specific payloads
5. **Debugging**: --debug flag surfaces aiomqtt logger + topic filtering; topic helpers in mqtt_client.py

## Do Not

- Add control commands (write operations) without explicit approval
- Change scope to web server, dashboard, or HA integration
- Use pip/poetry instead of `uv`
- Log secrets (accessKey, secretKey, tokens)
- Commit .env with real credentials
