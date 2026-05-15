"""Typer CLI entry point for ecoflow-delta.

Commands intentionally do as little as possible beyond glueing the client,
models, and store together. Anything you would want to script (parsing
JSON, normalizing fields, querying the DB) lives in importable modules
and is independently tested.
"""

from __future__ import annotations

import json
import re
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


if __name__ == "__main__":  # pragma: no cover
    app()
