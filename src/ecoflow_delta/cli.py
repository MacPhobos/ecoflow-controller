"""Typer CLI entry point for ecoflow-delta.

Commands intentionally do as little as possible beyond glueing the client,
models, and store together. Anything you would want to script (parsing
JSON, normalizing fields, querying the DB) lives in importable modules
and is independently tested.
"""

from __future__ import annotations

import asyncio
import contextlib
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
from .client import EcoFlowClient, WakeProbeResult, iot_open_wake_probe
from .config import Settings
from .errors import EcoFlowAPIError, EcoFlowError
from .models import EcoFlowDevice, normalize_status
from .mqtt_auth import get_mqtt_credentials
from .mqtt_client import (
    JSON_OFFLINE_TYPE_NAME,
    JSON_QUOTA_TYPE_NAME,
    RequestFormat,
    StreamStats,
    stream_telemetry,
)
from .mqtt_decode import DecodedMessage

# Module-level logger. INFO-level messages here are surfaced to stderr
# only when --debug is set (see _configure_debug_logging below); under
# normal operation they're suppressed so the CLI's "user" output stays
# in stdout via the Rich console.
logger = logging.getLogger(__name__)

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


# Default cadence for the --poll-interval background republisher when
# --continuous is set. Mirrors upstream's 5-minute "latestQuotas" poll
# (see foxthefox/ioBroker.ecoflow-mqtt main.js around the
# ``setInterval(this.config.intervalQuotaRefresh)`` call — the upstream
# default is 5 minutes per the adapter config).
_DEFAULT_POLL_INTERVAL_SECONDS = 300.0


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
    poll_interval: float = typer.Option(
        -1.0,
        "--poll-interval",
        help=(
            "Seconds between background re-publishes of the latestQuotas "
            "request. Default: 300s (5 min) when --continuous is set, 0 "
            "(one-shot, no re-publish) otherwise. Pass 0 to disable explicitly."
        ),
    ),
    reauth_interval: float = typer.Option(
        0.0,
        "--reauth-interval",
        help=(
            "EXPERIMENTAL: seconds between full disconnect + re-auth + "
            "reconnect cycles. Tests whether a fresh authenticated session "
            "re-activates an idle device cloud-side. 0 disables. Requires "
            "--continuous to be useful."
        ),
    ),
    wake_probe: bool = typer.Option(
        False,
        "--wake-probe",
        help=(
            "EXPERIMENTAL: before MQTT connect (and periodically when "
            "--continuous), issue a developer-key-signed GET to "
            "/iot-open/sign/device/quota/all. The DELTA 3 Plus returns 422 "
            "for this endpoint, but the call itself may serve as a wake-up "
            "signal cloud-side. Log latency + code for each probe."
        ),
    ),
    wake_interval: float = typer.Option(
        120.0,
        "--wake-interval",
        help=(
            "Seconds between wake probes inside the --continuous loop. "
            "Ignored unless --wake-probe is set. Default: 120s."
        ),
    ),
    raw: bool = typer.Option(
        False,
        "--raw",
        help="Print every decoded field instead of the curated summary.",
    ),
    quiet: bool = typer.Option(
        False,
        "--quiet",
        help=(
            "Suppress per-message stdout rendering for control-plane "
            "messages (ACKs, offline markers). Only routable telemetry "
            "(JsonQuotaData, DisplayPropertyUpload, RuntimePropertyUpload, "
            "BMSHeartBeatReport, CMSHeartBeatReport) is printed. "
            "ACKs and offline markers are still counted in stats and appear "
            "in the final timeout/exit diagnostic. "
            "Orthogonal to --debug: --debug controls aiomqtt wire logging on "
            "stderr; --quiet controls our own per-message stdout rendering. "
            "Both flags can be active simultaneously."
        ),
    ),
    debug: bool = typer.Option(
        False,
        "--debug",
        help=(
            "Enable wire-level debug: subscribe to /app/<userId>/# wildcard, "
            "log every incoming topic + byte length, and surface aiomqtt's "
            "internal logger to stderr. "
            "Orthogonal to --quiet: --debug controls aiomqtt wire logging on "
            "stderr; --quiet controls our own per-message stdout rendering. "
            "Both flags can be active simultaneously."
        ),
    ),
    request_format: str = typer.Option(
        "json",
        "--request-format",
        help=(
            "Wire format for the latestQuotas request: 'json' (default — "
            "matches tolwi's known-working DELTA_PRO_3 / D361 path) or "
            "'protobuf' (legacy). The DELTA 3 Plus appears to require "
            "JSON for the cloud-side activation signal that prevents the "
            "code=-2 'device offline' response we've otherwise been hitting. "
            "Use 'protobuf' to A/B test against the original path."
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

    if request_format not in ("json", "protobuf"):
        raise _fail(f"--request-format must be 'json' or 'protobuf' (got {request_format!r})")
    typed_request_format: RequestFormat = "json" if request_format == "json" else "protobuf"

    if debug:
        _configure_debug_logging()

    # Resolve the poll-interval default lazily: -1 means "user didn't
    # pass --poll-interval, derive a sensible default from --continuous".
    # 0 means "user explicitly disabled it." Any positive value is used
    # as-is.
    resolved_poll_interval = poll_interval
    if resolved_poll_interval < 0:
        resolved_poll_interval = _DEFAULT_POLL_INTERVAL_SECONDS if continuous else 0.0

    if reauth_interval > 0 and not continuous:
        _err_console.print(
            "[yellow]warning:[/yellow] --reauth-interval is only meaningful with "
            "--continuous; ignoring."
        )
        reauth_interval = 0.0

    try:
        asyncio.run(
            _run_mqtt_status(
                settings=settings,
                email=email,
                password=password,
                device_sn=sn,
                timeout=timeout,
                continuous=continuous,
                raw=raw,
                debug=debug,
                quiet=quiet,
                poll_interval=resolved_poll_interval,
                reauth_interval=reauth_interval,
                wake_probe_enabled=wake_probe,
                wake_interval=wake_interval,
                request_format=typed_request_format,
            )
        )
    except EcoFlowError as exc:
        raise _fail(str(exc)) from exc
    except KeyboardInterrupt:
        # Ctrl-C in continuous mode is the documented exit path; print a
        # newline so the user's shell prompt lands on its own line.
        _console.print()


# Backoff cap for failed re-auth cycles. Capped at 60s so a long-running
# poller doesn't end up sleeping minutes between auth retries — the user
# almost always wants the next attempt to happen "soon" after a hiccup.
_REAUTH_BACKOFF_CAP_SECONDS = 60.0
_REAUTH_BACKOFF_BASE_SECONDS = 1.0


async def _run_mqtt_status(
    *,
    settings: Settings,
    email: str,
    password: str,
    device_sn: str,
    timeout: float,
    continuous: bool,
    raw: bool,
    debug: bool,
    quiet: bool = False,
    poll_interval: float = 0.0,
    reauth_interval: float = 0.0,
    wake_probe_enabled: bool = False,
    wake_interval: float = 120.0,
    request_format: RequestFormat = "json",
) -> None:
    """Authenticate, subscribe, and pretty-print decoded telemetry.

    Separated from the CLI command so it can be exercised in an event loop
    without going through Typer's argument parsing — useful if someone
    embeds the package as a library later.

    The ``timeout`` value bounds *only* the wait for the first envelope.
    Once one decoded message has been printed, the timeout is dropped so
    ``--continuous`` runs indefinitely (Ctrl-C is the documented exit).

    When ``reauth_interval > 0`` we run an outer loop that recreates the
    inner stream after that many seconds, re-running the consumer auth
    flow each cycle. The first cycle still respects ``timeout``;
    subsequent cycles do not (the user has already proven the
    auth/subscribe path works).

    When ``wake_probe_enabled`` is true, we fire an IoT Open
    ``/quota/all`` GET against ``device_sn`` before the MQTT connect and
    (in continuous mode) every ``wake_interval`` seconds inside the loop.
    Each probe result is appended to ``wake_probe_history`` and logged.
    """
    stats = StreamStats()
    wake_probe_history: list[WakeProbeResult] = []

    # Probe ONCE before any MQTT activity — testable on its own without
    # --continuous, which the user explicitly asked for.
    if wake_probe_enabled:
        _do_wake_probe(settings, device_sn, wake_probe_history, label="initial")

    if reauth_interval <= 0:
        # Single-session mode: one auth, one stream, one timeout window.
        await _run_one_session(
            settings=settings,
            email=email,
            password=password,
            device_sn=device_sn,
            timeout=timeout,
            continuous=continuous,
            raw=raw,
            debug=debug,
            quiet=quiet,
            poll_interval=poll_interval,
            stats=stats,
            first_session=True,
            wake_probe_enabled=wake_probe_enabled,
            wake_interval=wake_interval,
            wake_probe_history=wake_probe_history,
            request_format=request_format,
        )
        return

    # Multi-session (experimental --reauth-interval) mode. The outer
    # loop never exits voluntarily; the user kills it with Ctrl-C.
    first_session = True
    while True:
        # Probe again before each re-auth cycle so any potential wake
        # effect is fresh entering the new session.
        if wake_probe_enabled and not first_session:
            _do_wake_probe(
                settings,
                device_sn,
                wake_probe_history,
                label=f"pre-reauth-{stats.reauth_cycles + 1}",
            )
        try:
            await asyncio.wait_for(
                _run_one_session(
                    settings=settings,
                    email=email,
                    password=password,
                    device_sn=device_sn,
                    timeout=timeout,
                    continuous=True,  # always continuous within a reauth window
                    raw=raw,
                    debug=debug,
                    quiet=quiet,
                    poll_interval=poll_interval,
                    stats=stats,
                    first_session=first_session,
                    wake_probe_enabled=wake_probe_enabled,
                    wake_interval=wake_interval,
                    wake_probe_history=wake_probe_history,
                    request_format=request_format,
                ),
                timeout=reauth_interval,
            )
            # _run_one_session returned cleanly (no exception, no Ctrl-C)
            # which under `continuous=True` shouldn't normally happen
            # except when the broker disconnects. Loop around and re-auth
            # in either case.
        except TimeoutError:
            # reauth_interval expired; this is the documented exit path
            # for one cycle. Fall through to the post-loop re-auth.
            pass
        except EcoFlowError as exc:
            # An error inside _run_one_session (auth failed, broker
            # rejected us, etc.) — don't bail; back off and retry.
            _err_console.print(f"[yellow]session ended:[/yellow] {exc}")

        first_session = False
        stats.reauth_cycles += 1
        _console.print(f"[dim]reauth cycle #{stats.reauth_cycles}: reconnecting…[/dim]")


async def _run_one_session(
    *,
    settings: Settings,
    email: str,
    password: str,
    device_sn: str,
    timeout: float,
    continuous: bool,
    raw: bool,
    debug: bool,
    quiet: bool = False,
    poll_interval: float,
    stats: StreamStats,
    first_session: bool,
    wake_probe_enabled: bool = False,
    wake_interval: float = 120.0,
    wake_probe_history: list[WakeProbeResult] | None = None,
    request_format: RequestFormat = "json",
) -> None:
    """Run one MQTT session: auth, connect, subscribe, stream.

    Factored out of :func:`_run_mqtt_status` so the outer re-auth loop
    can drive multiple sessions without duplicating the per-session
    drain logic. ``first_session`` controls whether the initial-publish
    timeout is enforced: on the first cycle it is; on subsequent cycles
    we trust that the wire path works and just stream.

    Auth failures during reconnect are retried with exponential backoff
    capped at 60s — a transient EcoFlow API hiccup shouldn't kill a
    long-running poller, but we also shouldn't hammer the API on a
    persistent failure.

    When ``wake_probe_enabled`` is set AND ``continuous`` is set, a
    background task fires an IoT Open wake probe every
    ``wake_interval`` seconds for the duration of this session. The
    initial probe happens upstream in :func:`_run_mqtt_status` so a
    single-shot ``--wake-probe`` (no ``--continuous``) still works.
    """
    if wake_probe_history is None:
        wake_probe_history = []
    _console.print(f"[dim]authenticating as {email}…[/dim]")
    creds = await _authenticate_with_backoff(email, password)
    _console.print(f"[dim]connecting to {creds.url()} (user_id={creds.user_id})…[/dim]")
    # Log a username prefix at INFO so the reauth experiment can prove
    # the credentials actually rotated between cycles. The prefix alone
    # is enough to tell distinct sessions apart; the rest of the username
    # plus the password we never log (they're secrets per upstream).
    logger.info(
        "session credentials: username_prefix=%s user_id=%s",
        creds.username[:8] if creds.username else "?",
        creds.user_id,
    )

    def _log_raw(topic: str, payload_len: int) -> None:
        _err_console.print(f"[dim]<- {topic} ({payload_len} bytes)[/dim]")

    stream = stream_telemetry(
        creds,
        device_sn,
        debug_wildcard=debug,
        stats=stats,
        on_raw_message=_log_raw if debug else None,
        poll_interval=poll_interval,
        request_format=request_format,
    )

    # Background wake-probe task — only active when both flags are set.
    # Single-shot ``--wake-probe`` (no --continuous) doesn't need this:
    # the initial probe already ran in _run_mqtt_status before we got
    # here.
    wake_task: asyncio.Task[None] | None = None
    if wake_probe_enabled and continuous and wake_interval > 0:
        wake_task = asyncio.create_task(
            _wake_probe_loop(settings, device_sn, wake_interval, wake_probe_history),
            name=f"ecoflow-wake-probe-{device_sn}",
        )

    try:
        first: DecodedMessage | None = None
        if first_session:
            # First cycle bounds the wait-for-first-routable-message by
            # timeout. We render unroutable headers (protobuf path) and
            # JSON offline markers in --debug but they do NOT count as
            # "first telemetry received" (otherwise an idle device's
            # cloud-ACK envelopes or "online=0" JSON replies would
            # silently satisfy the timeout and suppress the diagnostic).
            try:
                async with asyncio.timeout(timeout):
                    async for decoded in stream:
                        if _is_non_telemetry_marker(decoded):
                            # --quiet suppresses per-message stderr rendering
                            # of control-plane markers (ACKs, offline). Stats
                            # are still updated upstream (in stream_telemetry
                            # and _json_reply_to_messages) and will appear in
                            # the final timeout/exit diagnostic.
                            if debug and not quiet:
                                _print_non_telemetry_marker(decoded)
                            continue
                        first = decoded
                        break
            except TimeoutError as exc:
                raise EcoFlowError(
                    _format_timeout_diagnostic(device_sn, timeout, stats, wake_probe_history)
                ) from exc

            if first is None:
                raise EcoFlowError("MQTT stream ended before any telemetry was received")

            _print_decoded(first, raw=raw)
            if not continuous:
                return

        # Continuous loop (within this session). On a reauth cycle the
        # outer wait_for will cancel this when reauth_interval expires.
        async for decoded in stream:
            if _is_non_telemetry_marker(decoded):
                # --quiet suppresses per-message stderr rendering of
                # control-plane markers. Counts still accumulate.
                if debug and not quiet:
                    _print_non_telemetry_marker(decoded)
                continue
            _print_decoded(decoded, raw=raw)
    finally:
        if wake_task is not None:
            wake_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await wake_task
        # Close the async generator so the MQTT context exits cleanly
        # (sends DISCONNECT, releases the TLS socket).
        await stream.aclose()


async def _authenticate_with_backoff(email: str, password: str) -> Any:
    """Run the consumer-app auth flow with exponential backoff on failure.

    The backoff is bounded at ``_REAUTH_BACKOFF_CAP_SECONDS`` so a
    persistently broken API endpoint doesn't drive the retry interval
    out to absurd values. We never give up on auth — the caller is
    expected to Ctrl-C if a reasonable number of attempts have failed.

    Returns the :class:`MqttCredentials` instance from
    :func:`mqtt_auth.get_mqtt_credentials` (typed as ``Any`` here to
    avoid a circular type-only import at the top of the module).
    """
    delay = _REAUTH_BACKOFF_BASE_SECONDS
    attempt = 0
    while True:
        attempt += 1
        try:
            return await get_mqtt_credentials(email, password)
        except EcoFlowError as exc:
            _err_console.print(
                f"[yellow]auth attempt {attempt} failed:[/yellow] {exc} (retrying in {delay:.1f}s)"
            )
            await asyncio.sleep(delay)
            delay = min(delay * 2.0, _REAUTH_BACKOFF_CAP_SECONDS)


def _do_wake_probe(
    settings: Settings,
    device_sn: str,
    history: list[WakeProbeResult],
    *,
    label: str,
) -> WakeProbeResult:
    """Run a single wake probe synchronously and log the result.

    Called from the synchronous main flow and from the async background
    loop (which schedules it via ``run_in_executor`` — we keep this
    function sync because :func:`iot_open_wake_probe` itself is sync).

    ``label`` is a short tag (e.g. ``"initial"``, ``"pre-reauth-2"``,
    ``"loop"``) that helps the user correlate INFO-log lines with where
    in the lifecycle the probe ran.
    """
    result = iot_open_wake_probe(settings, device_sn)
    history.append(result)
    logger.info(
        "wake-probe[%s]: http_ok=%s code=%r latency=%.0fms msg=%r",
        label,
        result.succeeded,
        result.code,
        result.latency_ms,
        result.message,
    )
    # Surface to stdout as well so users running without --debug still
    # see the probe result. Keep the line short.
    _console.print(
        f"[dim]wake-probe[{label}]: http_ok={result.succeeded} "
        f"code={result.code} latency={result.latency_ms:.0f}ms[/dim]"
    )
    return result


async def _wake_probe_loop(
    settings: Settings,
    device_sn: str,
    interval: float,
    history: list[WakeProbeResult],
) -> None:
    """Background async loop firing one wake probe every ``interval``.

    The probe itself is synchronous httpx; we offload it to the default
    executor so it doesn't block the event loop (the EcoFlow API has
    been observed to occasionally take 1-2 seconds to respond, which
    would otherwise stall the MQTT stream pump).

    Cancellation is the documented exit path.
    """
    cycle = 0
    while True:
        try:
            await asyncio.sleep(interval)
        except asyncio.CancelledError:
            raise
        cycle += 1
        loop = asyncio.get_running_loop()
        label = f"loop-{cycle}"  # bind eagerly so the lambda closure is safe
        try:
            await loop.run_in_executor(
                None,
                lambda label=label: _do_wake_probe(settings, device_sn, history, label=label),
            )
        except Exception as exc:  # pragma: no cover — _do_wake_probe shouldn't raise
            # _do_wake_probe is supposed to catch everything; if it
            # doesn't, log and keep looping rather than killing the task.
            logger.warning("wake-probe loop iteration %d raised unexpectedly: %s", cycle, exc)


def _is_non_telemetry_marker(decoded: DecodedMessage) -> bool:
    """Return True if ``decoded`` is a control-plane envelope, not telemetry.

    Three shapes count as non-telemetry:

    * ``UnroutableHeader`` — the protobuf-path catch-all (cloud-ACK,
      code=-2, unknown cmd_func/cmd_id). Pre-existing behavior.
    * ``JsonOfflineMarker`` — the JSON-path "device offline" reply
      (``data.online != 1``). Semantic twin of code=-2 in the protobuf
      path.
    * ``JsonQuotaData`` is NOT in this list — it's the JSON-path
      successful telemetry payload and should clear the watchdog.
    """
    return decoded.type_name in ("UnroutableHeader", JSON_OFFLINE_TYPE_NAME)


def _print_non_telemetry_marker(decoded: DecodedMessage) -> None:
    """Dispatch to the right --debug rendering for a non-telemetry marker."""
    if decoded.type_name == JSON_OFFLINE_TYPE_NAME:
        online = decoded.fields.get("online", "?")
        _err_console.print(
            f"[yellow]<- JSON device offline (data.online={online}, "
            "operate_type=latestQuotas)[/yellow]"
        )
        return
    _print_unroutable_header(decoded)


def _print_unroutable_header(decoded: DecodedMessage) -> None:
    """Render an unroutable Header in --debug mode.

    Three visual classes:

    * Device-offline (``code=='-2'``) — the broker is affirmatively
      saying the device is offline cloud-side. Rendered as a one-line
      red note. This is the single most important diagnostic — it
      pinpoints the failure mode exactly.
    * Cloud ACKs (cmd_func=0, cmd_id=0, only seq populated) — the
      broker's content-free "got it" envelope. One dim line so it
      doesn't crowd the screen on a busy idle device.
    * Other unroutables (real but unrouted cmd_func/cmd_id) — a small
      yellow table so they stand out as "maybe new firmware, look
      closer".
    """
    if decoded.is_device_offline():
        seq_str = str(decoded.seq) if decoded.seq is not None else "?"
        _err_console.print(
            f"[yellow]<- device offline (cloud reports code=-2, seq={seq_str})[/yellow]"
        )
        return

    if decoded.is_cloud_ack():
        seq_str = str(decoded.seq) if decoded.seq is not None else "?"
        _err_console.print(
            f"[dim]<- cloud-ACK envelope (seq={seq_str}, "
            f"hex={decoded.raw_payload_hex or '-'})[/dim]"
        )
        return

    title = (
        f"UnroutableHeader cmd_func={decoded.cmd_func} cmd_id={decoded.cmd_id} (seq={decoded.seq})"
    )
    table = Table(title=title, title_style="yellow")
    table.add_column("field", style="cyan")
    table.add_column("value", style="white")
    for k, v in sorted(decoded.fields.items()):
        table.add_row(k, _stringify_field(v))
    if decoded.raw_payload_hex:
        table.add_row("pdata_hex", decoded.raw_payload_hex)
    _err_console.print(table)


def _format_timeout_diagnostic(
    device_sn: str,
    timeout: float,
    stats: StreamStats,
    wake_probes: list[WakeProbeResult] | None = None,
) -> str:
    """Build a one-paragraph error message with what (if anything) we saw.

    The old "timed out after 30s" message is true but unhelpful — it
    can't distinguish:

    * "broker is unreachable" (ZERO messages),
    * "broker affirmatively reports device offline" (code=-2 envelopes),
    * "broker is acking but device is idle" (only cloud_ack envelopes,
      no code=-2),
    * "broker is chatty on topics/inners we don't decode" (some
      unroutable headers, none routable),
    * "broker pushed routable data but no telemetry surfaced before the
      timeout" (rare; usually a decode bug, not a cloud bug).

    Surface the per-topic counters, ACK count, offline count, publish-
    success flag, and (if provided) the last few IoT Open wake-probe
    results so the user can tell those cases apart at a glance.
    """
    parts: list[str] = [
        f"timed out after {timeout:g}s waiting for telemetry for device {device_sn}.",
    ]

    if stats.request_published:
        parts.append("latestQuotas request was published successfully.")
    else:
        parts.append("latestQuotas request was NOT published (publish call failed).")

    if stats.total_messages == 0:
        # Path 1: broker delivered nothing. Existing diagnostic is still
        # the right one — device is likely offline at the network layer,
        # or our subscription didn't take.
        parts.append(
            "Broker delivered ZERO messages during the wait — the connection may be "
            "subscribed but the cloud has nothing to send. If `ecoflow devices` shows "
            "the unit as offline, MQTT cannot return live data: power on / wake the "
            "device and retry."
        )
    elif (
        stats.device_offline_count > 0
        and stats.cloud_ack_count == 0
        and stats.unroutable_header_count == 0
    ):
        # Path 2: broker affirmatively reports the device offline
        # cloud-side. This is upstream's documented "code=-2" path. The
        # device is reachable to the cloud (we're getting responses) but
        # the cloud is telling us it's not currently online.
        parts.append(
            f"device {device_sn} is OFFLINE (cloud reports code=-2). The EcoFlow "
            f"broker responded to our latestQuotas request with "
            f"{stats.device_offline_count} offline-marker envelope(s) and no telemetry. "
            "This is upstream's documented offline path (ecoflow_utils.js:318-322): "
            "the cloud has lost contact with the unit. "
            "Power-cycle the device or wait for it to reconnect, then retry."
        )
    elif (
        stats.cloud_ack_count > 0
        and stats.unroutable_header_count == 0
        and stats.device_offline_count == 0
    ):
        # Path 3: broker acked with the minimal "device is idle" envelope.
        # This is the empirical 7-byte-ACK case — surface it explicitly
        # so the user knows the cloud heard our request and chose not to
        # forward it to the device. The fix is to wake the official app
        # OR experiment with the --reauth-interval flag.
        parts.append(
            f"device {device_sn} is IDLE cloud-side. The EcoFlow broker "
            f"acknowledged our latestQuotas request ({stats.cloud_ack_count} "
            "ACK-only response(s) received) but no telemetry data was returned. "
            "This typically means the device's cloud-side session has expired "
            "(~15 min after last EcoFlow app use). "
            "To re-activate: open the EcoFlow mobile app once. "
            "To test whether a fresh auth cycle re-activates the device "
            "autonomously, try: "
            "uv run ecoflow mqtt-status --continuous --reauth-interval 600 --debug"
        )
    else:
        # Path 4: messages arrived but none decoded to routable inners.
        # Either we saw non-ACK unroutables (new firmware messages?) or
        # the broker is delivering on a topic we don't decode at all.
        top = stats.topic_counts.most_common(5)
        summary = ", ".join(f"{t}={n}" for t, n in top)
        ack_note = ""
        if stats.cloud_ack_count > 0:
            # Mixed case: some cloud-acks AND some other unroutables.
            ack_note = f" {stats.cloud_ack_count} were cloud-ACK envelopes;"
        offline_note = ""
        if stats.device_offline_count > 0:
            offline_note = f" {stats.device_offline_count} were device-offline (code=-2) markers;"
        unroutable_note = ""
        if stats.unroutable_header_count > 0:
            unroutable_note = (
                f" {stats.unroutable_header_count} were unroutable headers "
                "(possible new firmware cmd_func/cmd_id);"
            )
        parts.append(
            f"Broker delivered {stats.total_messages} message(s) on "
            f"{len(stats.topic_counts)} topic(s): {summary}."
            f"{ack_note}{offline_note}{unroutable_note} "
            "None decoded to a routable inner message. Re-run with --debug to log "
            "every topic + byte length."
        )

    # If --wake-probe was active, surface the most recent probe result(s).
    # We cap at three so the diagnostic stays readable; the rest already
    # logged to INFO as they happened.
    if wake_probes:
        recent = wake_probes[-3:]
        rendered = "; ".join(
            f"http_ok={p.succeeded} code={p.code} latency={p.latency_ms:.0f}ms" for p in recent
        )
        parts.append(f"Recent wake-probe result(s): {rendered}.")

    return " ".join(parts)


def _print_decoded(decoded: DecodedMessage, *, raw: bool) -> None:
    """Render one DecodedMessage as a Rich table.

    In ``raw`` mode every protobuf field is printed; otherwise we surface
    a small curated set per inner type. The curated set is intentionally
    short — it's the "did the connection work?" view, not the full data
    dictionary.

    JSON-derived messages (``type_name == "JsonQuotaData"``) use a
    different rendering — there is no protobuf cmd_func/cmd_id, and the
    DELTA_PRO_3's JSON snapshot uses EcoFlow's hierarchical dotted key
    names (``pd.soc``, ``bms_emsStatus.maxChargeSoc``, etc.) that group
    naturally by prefix.
    """
    if decoded.type_name == JSON_QUOTA_TYPE_NAME:
        _print_json_quota_data(decoded)
        return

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


def _print_json_quota_data(decoded: DecodedMessage) -> None:
    """Render a JSON ``latestQuotas`` snapshot as one or more Rich tables.

    Two layout strategies depending on the reply's actual shape:

    * If the dict has a ``quotaMap`` key (tolwi's documented shape per
      ``BaseInternalDevice._prepare_data_get_reply_topic``), we render
      the contents of ``quotaMap`` grouped by dotted-prefix (``pd.*``,
      ``bms_emsStatus.*``, ``mppt.*``, etc.). Each group becomes its
      own table for readability.

    * If the dict is already flat (``{"pd.soc": 87, ...}``) — sometimes
      observed in the wild as a hoisted variant — we group those keys
      the same way directly.

    Empty / unrecognized shapes fall back to a single dump table.
    """
    data = decoded.fields

    if "quotaMap" in data and isinstance(data["quotaMap"], dict):
        quota_map = data["quotaMap"]
        title_prefix = f"JsonQuotaData (online={data.get('online', '?')})"
    elif any(isinstance(k, str) and "." in k for k in data):
        # Flat hoisted form: the top-level dict already contains the
        # dotted keys we'd otherwise find inside quotaMap.
        quota_map = data
        title_prefix = "JsonQuotaData"
    else:
        # Unrecognized — just dump everything as one table so the user
        # can see what the broker actually sent.
        table = Table(title="JsonQuotaData (unrecognized shape)")
        table.add_column("field", style="cyan")
        table.add_column("value", style="white")
        for k, v in sorted(data.items()):
            table.add_row(str(k), _stringify_field(v))
        _console.print(table)
        return

    # Group keys by dotted-prefix. Keys with no dot go into a synthetic
    # "(top-level)" group so they're still rendered.
    grouped: dict[str, list[tuple[str, Any]]] = {}
    for key, value in quota_map.items():
        key_str = str(key)
        prefix = key_str.split(".", 1)[0] if "." in key_str else "(top-level)"
        grouped.setdefault(prefix, []).append((key_str, value))

    if not grouped:
        _console.print(f"[yellow]{title_prefix}[/yellow] [dim](empty quotaMap)[/dim]")
        return

    # Render one Rich table per prefix group, sorted by group name so
    # output is stable across runs.
    for prefix in sorted(grouped.keys()):
        table = Table(title=f"{title_prefix} — {prefix}.*")
        table.add_column("field", style="cyan")
        table.add_column("value", style="white")
        for k, v in sorted(grouped[prefix], key=lambda kv: kv[0]):
            table.add_row(k, _stringify_field(v))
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
