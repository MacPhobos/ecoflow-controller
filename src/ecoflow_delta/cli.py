"""Typer CLI entry point for ecoflow-delta.

Commands intentionally do as little as possible beyond glueing the client,
models, and store together. Anything you would want to script (parsing
JSON, normalizing fields, querying the DB) lives in importable modules
and is independently tested.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import typer
from rich.console import Console
from rich.table import Table

from . import store
from .client import EcoFlowClient
from .config import Settings
from .errors import EcoFlowAPIError, EcoFlowError
from .models import EcoFlowDevice, normalize_status
from .mqtt_auth import get_mqtt_credentials
from .mqtt_client import StreamStats, stream_telemetry
from .mqtt_decode import DecodedMessage

app = typer.Typer(
    help=(
        "Read-only telemetry collector for the EcoFlow DELTA 3 Plus. "
        "Use 'capture-raw' first to discover your device's response shape, "
        "then 'status' / 'poll' to record normalized readings."
    ),
    no_args_is_help=True,
    add_completion=False,
)

# Module-level console so commands can share a single output stream without
# threading a Console object through every function. This is not mutable
# state in the dangerous sense — it's a logger.
_console = Console()
_err_console = Console(stderr=True)


def _fail(message: str) -> typer.Exit:
    """Print ``message`` to stderr in red and return a typer.Exit(1).

    Helper exists so the call site reads ``raise _fail(...)`` instead of
    splitting the print/exit into two statements.
    """
    _err_console.print(f"[bold red]error:[/bold red] {message}")
    return typer.Exit(code=1)


def _utc_timestamp() -> str:
    """Filesystem-safe UTC ISO timestamp (colons replaced with hyphens)."""
    return datetime.now(UTC).isoformat().replace(":", "-")


_SAFE_SN_RE = re.compile(r"[^A-Za-z0-9_-]")


def _safe_sn(serial_number: str) -> str:
    """Strip characters that would make ``serial_number`` an unfriendly filename."""
    cleaned = _SAFE_SN_RE.sub("_", serial_number)
    return cleaned or "unknown"


def _save_sample(directory: Path, name: str, payload: Any) -> Path:
    """Write ``payload`` as JSON to ``directory/name`` and return the path."""
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / name
    with target.open("w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, sort_keys=True, ensure_ascii=False)
    return target


def _resolve_device_sn(settings: Settings, override: str | None) -> str:
    """Determine which device serial to operate on.

    Priority: explicit CLI argument > settings default > error. The error
    case is interactive-friendly: it tells the user exactly where to
    configure the value.
    """
    if override:
        return override
    if settings.default_device_sn:
        return settings.default_device_sn
    raise _fail(
        "no device serial number provided. Pass --device-sn SN or set "
        "ECOFLOW_DEFAULT_DEVICE_SN in your environment."
    )


# ---------------------------------------------------------------------------
# devices
# ---------------------------------------------------------------------------


@app.command()
def devices() -> None:
    """List devices visible to the configured EcoFlow account.

    Also saves the raw API response to ``samples/devices-<timestamp>.json``
    so you can inspect what the API actually returned.
    """
    settings = Settings()
    try:
        with EcoFlowClient(settings) as client:
            envelope = client.list_devices()
    except EcoFlowError as exc:
        raise _fail(str(exc)) from exc

    # The list itself usually lives under ``data`` but EcoFlow has shipped
    # responses that put it elsewhere. Be defensive.
    raw_list = envelope.get("data") or envelope.get("devices") or []
    if not isinstance(raw_list, list):
        raw_list = [raw_list]

    devices_parsed: list[EcoFlowDevice] = [
        EcoFlowClient.device_from_list_entry(entry) for entry in raw_list if isinstance(entry, dict)
    ]

    sample_path = _save_sample(
        settings.sample_dir,
        f"devices-{_utc_timestamp()}.json",
        envelope,
    )

    if not devices_parsed:
        _console.print(
            "[yellow]No devices returned. Inspect[/yellow] "
            f"[cyan]{sample_path}[/cyan] [yellow]for raw response.[/yellow]"
        )
        return

    table = Table(title="EcoFlow devices")
    table.add_column("name", style="cyan")
    table.add_column("serial", style="white")
    table.add_column("model", style="magenta")
    table.add_column("online", style="green")
    for d in devices_parsed:
        table.add_row(
            d.name or "?",
            d.serial_number or "?",
            d.model or "?",
            _format_bool(d.online),
        )
    _console.print(table)
    _console.print(f"[dim]raw response saved to {sample_path}[/dim]")


def _format_bool(value: bool | None) -> str:
    if value is None:
        return "?"
    return "yes" if value else "no"


# ---------------------------------------------------------------------------
# status
# ---------------------------------------------------------------------------


@app.command()
def status(
    device_sn: str | None = typer.Option(
        None,
        "--device-sn",
        help="DELTA 3 Plus serial number. Defaults to ECOFLOW_DEFAULT_DEVICE_SN.",
    ),
) -> None:
    """Fetch and normalize current status for one device."""
    settings = Settings()
    sn = _resolve_device_sn(settings, device_sn)

    try:
        with EcoFlowClient(settings) as client:
            envelope = client.get_device_quota_all(sn)
    except EcoFlowError as exc:
        raise _fail(str(exc)) from exc

    sample_path = _save_sample(
        settings.sample_dir,
        f"status-{_safe_sn(sn)}-{_utc_timestamp()}.json",
        envelope,
    )

    raw_data = envelope.get("data") if isinstance(envelope.get("data"), dict) else envelope
    status_obj = normalize_status(sn, raw_data if isinstance(raw_data, dict) else {})

    table = Table(title=f"DELTA 3 Plus status — {sn}")
    table.add_column("field", style="cyan")
    table.add_column("value", style="white")
    table.add_row("captured_at", status_obj.captured_at.isoformat())
    table.add_row("battery_percent", _fmt_float(status_obj.battery_percent, "%"))
    table.add_row("input_watts", _fmt_float(status_obj.input_watts, " W"))
    table.add_row("output_watts", _fmt_float(status_obj.output_watts, " W"))
    table.add_row("solar_input_watts", _fmt_float(status_obj.solar_input_watts, " W"))
    table.add_row("grid_input_watts", _fmt_float(status_obj.grid_input_watts, " W"))
    table.add_row("ac_output_enabled", _format_bool(status_obj.ac_output_enabled))
    table.add_row("dc_output_enabled", _format_bool(status_obj.dc_output_enabled))
    _console.print(table)
    _console.print(f"[dim]raw response saved to {sample_path}[/dim]")

    missing = status_obj.missing_fields()
    if missing:
        _console.print("[yellow]warning:[/yellow] could not normalize: " + ", ".join(missing))
        _console.print(
            f"[yellow]inspect {sample_path} and update CANDIDATE_PATHS in models.py[/yellow]"
        )


def _fmt_float(value: float | None, suffix: str = "") -> str:
    if value is None:
        return "n/a"
    return f"{value:.2f}{suffix}"


# ---------------------------------------------------------------------------
# capture-raw
# ---------------------------------------------------------------------------


@app.command("capture-raw")
def capture_raw(
    device_sn: str = typer.Option(
        ...,
        "--device-sn",
        help="DELTA 3 Plus serial number to capture.",
    ),
) -> None:
    """Save raw device-list and quota-all responses; do not normalize.

    Use this when you're trying to figure out the actual JSON shape your
    firmware returns so you can update CANDIDATE_PATHS in ``models.py``.
    """
    settings = Settings()

    try:
        with EcoFlowClient(settings) as client:
            devices_envelope = client.list_devices()
            status_envelope = client.get_device_quota_all(device_sn)
    except EcoFlowError as exc:
        raise _fail(str(exc)) from exc

    ts = _utc_timestamp()
    safe_sn = _safe_sn(device_sn)
    devices_path = _save_sample(settings.sample_dir, f"devices-{ts}.json", devices_envelope)
    status_path = _save_sample(settings.sample_dir, f"status-{safe_sn}-{ts}.json", status_envelope)
    _console.print(f"[green]saved[/green] {devices_path}")
    _console.print(f"[green]saved[/green] {status_path}")


# ---------------------------------------------------------------------------
# poll
# ---------------------------------------------------------------------------


_MIN_POLL_INTERVAL_SECONDS = 15


@app.command()
def poll(
    device_sn: str | None = typer.Option(
        None,
        "--device-sn",
        help="DELTA 3 Plus serial number. Defaults to ECOFLOW_DEFAULT_DEVICE_SN.",
    ),
    interval: int = typer.Option(
        30,
        "--interval",
        help=(
            f"Seconds between polls. Must be >= {_MIN_POLL_INTERVAL_SECONDS} "
            "to avoid hammering the EcoFlow API."
        ),
    ),
) -> None:
    """Continuously poll a device and (if the DB exists) persist readings.

    Ctrl-C exits cleanly with a summary line. Per-iteration API errors are
    logged and the loop continues; auth/config errors abort immediately.
    """
    if interval < _MIN_POLL_INTERVAL_SECONDS:
        raise _fail(
            f"--interval must be at least {_MIN_POLL_INTERVAL_SECONDS} seconds (got {interval})"
        )

    settings = Settings()
    sn = _resolve_device_sn(settings, device_sn)
    persist = settings.db_path.exists()
    if not persist:
        _console.print(
            f"[yellow]note:[/yellow] {settings.db_path} does not exist; "
            "readings will be printed but not saved. Run `ecoflow init-db` to enable persistence."
        )

    success_count = 0
    error_count = 0
    try:
        with EcoFlowClient(settings) as client:
            while True:
                try:
                    envelope = client.get_device_quota_all(sn)
                    raw = envelope.get("data")
                    raw_dict = raw if isinstance(raw, dict) else envelope
                    status_obj = normalize_status(sn, raw_dict)
                    if persist:
                        store.insert_status(settings.db_path, status_obj)
                    success_count += 1
                    _console.print(
                        f"[dim]{status_obj.captured_at.isoformat()}[/dim]  "
                        f"soc={_fmt_float(status_obj.battery_percent, '%')}  "
                        f"in={_fmt_float(status_obj.input_watts, ' W')}  "
                        f"out={_fmt_float(status_obj.output_watts, ' W')}"
                    )
                except EcoFlowAPIError as exc:
                    # API hiccups (transient 5xx, code != 0) shouldn't kill
                    # the poller — note and move on.
                    error_count += 1
                    _err_console.print(f"[yellow]api error:[/yellow] {exc}")
                except EcoFlowError as exc:
                    # Anything else (auth, config) is fatal — no point
                    # spinning if our credentials are wrong.
                    raise _fail(str(exc)) from exc

                time.sleep(interval)
    except KeyboardInterrupt:
        _console.print(
            f"\n[bold]stopped.[/bold] {success_count} successful poll(s), "
            f"{error_count} api error(s)."
        )


# ---------------------------------------------------------------------------
# init-db
# ---------------------------------------------------------------------------


@app.command("init-db")
def init_db() -> None:
    """Create the SQLite schema for poll-based persistence."""
    settings = Settings()
    try:
        store.init_db(settings.db_path)
    except EcoFlowError as exc:
        raise _fail(str(exc)) from exc
    _console.print(f"[green]initialized[/green] {settings.db_path}")


# ---------------------------------------------------------------------------
# mqtt-status
# ---------------------------------------------------------------------------


# Loggers that --debug surfaces. ``ecoflow_delta`` covers our own
# mqtt_client.py / mqtt_decode.py log lines; ``mqtt`` is the default
# logger aiomqtt's Client wires into paho-mqtt (verified via inspection
# of .venv/.../aiomqtt/client.py — ``MQTT_LOGGER = getLogger("mqtt")``).
# ``paho.mqtt.client`` is included defensively in case aiomqtt or paho
# changes the wiring in a future release.
_DEBUG_LOGGER_NAMES: tuple[str, ...] = ("ecoflow_delta", "mqtt", "paho.mqtt.client")


def _configure_debug_logging() -> None:
    """Route the relevant loggers to stderr at DEBUG level.

    Called from the --debug flag path. We attach handlers to specific
    named loggers rather than the root logger so we don't accidentally
    drag in chatty unrelated libraries (httpx, asyncio, etc.).

    Idempotent: re-invoking it doesn't pile up duplicate handlers, which
    matters if a future caller wires --debug from a long-running process.
    """
    handler = logging.StreamHandler(stream=sys.stderr)
    handler.setLevel(logging.DEBUG)
    handler.setFormatter(logging.Formatter("[%(asctime)s] %(name)s %(levelname)s: %(message)s"))
    # Tag the handler so we can deduplicate on re-invocation.
    handler.set_name("ecoflow-mqtt-debug")

    for name in _DEBUG_LOGGER_NAMES:
        target = logging.getLogger(name)
        target.setLevel(logging.DEBUG)
        already_attached = any(h.get_name() == "ecoflow-mqtt-debug" for h in target.handlers)
        if not already_attached:
            target.addHandler(handler)
        # Don't bubble to root — keeps the stderr output focused.
        target.propagate = False


@app.command("mqtt-status")
def mqtt_status(
    device_sn: str | None = typer.Option(
        None,
        "--device-sn",
        help="DELTA 3 Plus serial number. Defaults to ECOFLOW_DEFAULT_DEVICE_SN.",
    ),
    timeout: float = typer.Option(
        30.0,
        "--timeout",
        help="Max seconds to wait for the first telemetry envelope.",
    ),
    continuous: bool = typer.Option(
        False,
        "--continuous",
        help="Keep streaming until Ctrl+C. Otherwise exit after the first envelope.",
    ),
    raw: bool = typer.Option(
        False,
        "--raw",
        help="Print every decoded field instead of the curated summary.",
    ),
    debug: bool = typer.Option(
        False,
        "--debug",
        help=(
            "Enable wire-level debug: subscribe to /app/<userId>/# wildcard, "
            "log every incoming topic + byte length, and surface aiomqtt's "
            "internal logger to stderr."
        ),
    ),
) -> None:
    """Fetch live telemetry via MQTT for a DELTA 3 Plus (D361 series).

    This complements the REST ``status`` command. For DELTA 3 Plus units
    EcoFlow has blocked the REST quota endpoint, so MQTT is the only path
    to live data. The RIVER 2 Pro still works on REST — use ``status`` for
    it.
    """
    settings = Settings()
    sn = _resolve_device_sn(settings, device_sn)
    try:
        email, password = settings.require_mqtt_credentials()
    except EcoFlowError as exc:
        raise _fail(str(exc)) from exc

    if debug:
        _configure_debug_logging()

    try:
        asyncio.run(
            _run_mqtt_status(
                email=email,
                password=password,
                device_sn=sn,
                timeout=timeout,
                continuous=continuous,
                raw=raw,
                debug=debug,
            )
        )
    except EcoFlowError as exc:
        raise _fail(str(exc)) from exc
    except KeyboardInterrupt:
        # Ctrl-C in continuous mode is the documented exit path; print a
        # newline so the user's shell prompt lands on its own line.
        _console.print()


async def _run_mqtt_status(
    *,
    email: str,
    password: str,
    device_sn: str,
    timeout: float,
    continuous: bool,
    raw: bool,
    debug: bool,
) -> None:
    """Authenticate, subscribe, and pretty-print decoded telemetry.

    Separated from the CLI command so it can be exercised in an event loop
    without going through Typer's argument parsing — useful if someone
    embeds the package as a library later.

    The ``timeout`` value bounds *only* the wait for the first envelope.
    Once one decoded message has been printed, the timeout is dropped so
    ``--continuous`` runs indefinitely (Ctrl-C is the documented exit).
    """
    _console.print(f"[dim]authenticating as {email}…[/dim]")
    creds = await get_mqtt_credentials(email, password)
    _console.print(f"[dim]connecting to {creds.url()} (user_id={creds.user_id})…[/dim]")

    stats = StreamStats()

    def _log_raw(topic: str, payload_len: int) -> None:
        # Only routed via stream_telemetry when debug is on, so no need
        # to gate inside the closure.
        _err_console.print(f"[dim]<- {topic} ({payload_len} bytes)[/dim]")

    stream = stream_telemetry(
        creds,
        device_sn,
        debug_wildcard=debug,
        stats=stats,
        on_raw_message=_log_raw if debug else None,
    )
    try:
        try:
            async with asyncio.timeout(timeout):
                first = await stream.__anext__()
        except TimeoutError as exc:
            raise EcoFlowError(_format_timeout_diagnostic(device_sn, timeout, stats)) from exc
        except StopAsyncIteration as exc:  # broker disconnected before any data
            raise EcoFlowError("MQTT stream ended before any telemetry was received") from exc

        _print_decoded(first, raw=raw)

        if not continuous:
            return

        # Unbounded loop until Ctrl-C / broker disconnect.
        async for decoded in stream:
            _print_decoded(decoded, raw=raw)
    finally:
        # Close the async generator so the MQTT context exits cleanly
        # (sends DISCONNECT, releases the TLS socket).
        await stream.aclose()


def _format_timeout_diagnostic(device_sn: str, timeout: float, stats: StreamStats) -> str:
    """Build a one-paragraph error message with what (if anything) we saw.

    The old "timed out after 30s" message is true but unhelpful — it
    can't distinguish "broker is unreachable", "broker is talking to us
    on topics we don't recognize", and "device is offline so nothing
    flows even though our subscription works". Surface the per-topic
    counters and the publish-success flag so the user can tell those
    cases apart at a glance.
    """
    parts: list[str] = [
        f"timed out after {timeout:g}s waiting for telemetry for device {device_sn}.",
    ]

    if stats.request_published:
        parts.append("latestQuotas request was published successfully.")
    else:
        parts.append("latestQuotas request was NOT published (publish call failed).")

    if stats.total_messages == 0:
        parts.append(
            "Broker delivered ZERO messages during the wait — the connection may be "
            "subscribed but the cloud has nothing to send. If `ecoflow devices` shows "
            "the unit as offline, MQTT cannot return live data: power on / wake the "
            "device and retry."
        )
    else:
        # Show the top 5 topics. In practice the EcoFlow broker emits
        # very few distinct topics per user so 5 is more than enough.
        top = stats.topic_counts.most_common(5)
        summary = ", ".join(f"{t}={n}" for t, n in top)
        parts.append(
            f"Broker delivered {stats.total_messages} message(s) on "
            f"{len(stats.topic_counts)} topic(s): {summary}. "
            "None decoded to a routable inner message. Re-run with --debug to log "
            "every topic + byte length."
        )

    return " ".join(parts)


def _print_decoded(decoded: DecodedMessage, *, raw: bool) -> None:
    """Render one DecodedMessage as a Rich table.

    In ``raw`` mode every protobuf field is printed; otherwise we surface
    a small curated set per inner type. The curated set is intentionally
    short — it's the "did the connection work?" view, not the full data
    dictionary.
    """
    title = (
        f"{decoded.type_name} "
        f"(cmd_func={decoded.cmd_func}, cmd_id={decoded.cmd_id}, "
        f"seq={decoded.seq})"
    )

    fields_to_show: list[tuple[str, str]]
    if raw:
        fields_to_show = [(k, _stringify_field(v)) for k, v in sorted(decoded.fields.items())]
    else:
        fields_to_show = _curated_fields_for(decoded)

    if not fields_to_show:
        _console.print(f"[yellow]{title}[/yellow] [dim](no fields)[/dim]")
        return

    table = Table(title=title)
    table.add_column("field", style="cyan")
    table.add_column("value", style="white")
    for k, v in fields_to_show:
        table.add_row(k, v)
    _console.print(table)


def _curated_fields_for(decoded: DecodedMessage) -> list[tuple[str, str]]:
    """Return a short, human-meaningful summary per inner message type.

    Field selection mirrors what the existing REST ``status`` command shows
    where possible (SOC, watts in/out) so the two CLIs feel related. For
    BMSHeartBeatReport we also include the per-pack identifier ``num``
    so the user can tell pack 0 / pack 1 / etc. apart.
    """
    f = decoded.fields
    keys: tuple[str, ...]
    if decoded.type_name == "DisplayPropertyUpload":
        keys = (
            "bms_batt_soc",
            "cms_batt_soc",
            "pow_in_sum_w",
            "pow_out_sum_w",
            "pow_get_ac_in",
            "pow_get_ac_out",
            "pow_get_pv",
            "pow_get_pv2",
            "pow_get_dc",
            "errcode",
            "pd_err_code",
        )
    elif decoded.type_name == "RuntimePropertyUpload":
        keys = (
            "bms_batt_vol",
            "bms_batt_amp",
            "bms_min_cell_vol",
            "bms_max_cell_vol",
            "temp_pcs_ac",
            "temp_pcs_dc",
            "plug_in_info_ac_in_vol",
            "plug_in_info_ac_in_amp",
            "plug_in_info_ac_out_vol",
            "plug_in_info_ac_out_amp",
        )
    elif decoded.type_name == "BMSHeartBeatReport":
        keys = (
            "num",
            "soc",
            "f32_show_soc",
            "vol",
            "amp",
            "temp",
            "cycles",
            "soh",
            "full_cap",
            "remain_cap",
            "input_watts",
            "output_watts",
        )
    elif decoded.type_name == "CMSHeartBeatReport":
        # CMSHeartBeatReport nests two sub-messages — flatten one level so
        # the user sees actual values rather than dict reprs.
        flat: list[tuple[str, str]] = []
        for sub_key in ("v1p0", "v1p3"):
            sub = f.get(sub_key)
            if isinstance(sub, dict):
                for k in (
                    "f32_lcd_show_soc",
                    "lcd_show_soc",
                    "chg_remain_time",
                    "dsg_remain_time",
                    "max_charge_soc",
                    "min_dsg_soc",
                    "ems_is_normal_flag",
                    "chg_disable_cond",
                    "dsg_disable_cond",
                    "sys_chg_dsg_state",
                ):
                    if k in sub:
                        flat.append((f"{sub_key}.{k}", _stringify_field(sub[k])))
        return flat
    else:  # pragma: no cover — _ROUTING is closed over these four names
        return [(k, _stringify_field(v)) for k, v in sorted(f.items())]

    return [(k, _stringify_field(f[k])) for k in keys if k in f]


def _stringify_field(value: Any) -> str:
    """Render a single field value for display.

    Floats round to 3 decimals (enough for V/A/W readings without dumping
    a long tail of float noise from the protobuf float32→float64 cast).
    Other types use their default repr.
    """
    if isinstance(value, float):
        return f"{value:.3f}"
    if isinstance(value, list):
        # Common case: BMS per-cell vectors. Truncate to keep the table tidy.
        if len(value) > 8:
            return f"[{', '.join(str(v) for v in value[:8])}, … ({len(value)} items)]"
        return "[" + ", ".join(str(v) for v in value) + "]"
    return str(value)


if __name__ == "__main__":  # pragma: no cover
    app()
