"""Pydantic models + JSON normalization helpers for the DELTA 3 Plus.

The EcoFlow IoT Open API exposes a per-device "quota all" payload whose
shape depends on firmware version and product model. Rather than hard-code
the field paths, we maintain a per-field list of *candidate* dotted paths
and pick the first one that resolves to a coercible value at normalization
time. This makes it cheap to support a new firmware: append another
candidate path and re-run the tests.

When fields don't resolve, :class:`DeltaStatus.missing_fields` reports
which normalized fields ended up as ``None``; the CLI surfaces this as a
warning so the user knows to run ``capture-raw`` and update the candidates.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Candidate paths
# ---------------------------------------------------------------------------
# Order matters: the first path that yields a coercible value wins. These
# are educated guesses based on publicly-shared EcoFlow API payloads; the
# real shape for any given DELTA 3 Plus firmware should be confirmed by
# running ``capture-raw`` and looking at samples/status-*.json.

CANDIDATE_PATHS: dict[str, tuple[str, ...]] = {
    "battery_percent": (
        "soc",
        "batterySoc",
        "battery_soc",
        "bmsMaster.soc",
        "data.soc",
        "data.params.soc",
        "data.bmsMaster.soc",
    ),
    "input_watts": (
        "inputWatts",
        "input_watts",
        "wattsIn",
        "data.inputWatts",
        "data.params.inputWatts",
        "pd.wattsInputSum",
        "data.pd.wattsInputSum",
    ),
    "output_watts": (
        "outputWatts",
        "output_watts",
        "wattsOut",
        "data.outputWatts",
        "data.params.outputWatts",
        "pd.wattsOutputSum",
        "data.pd.wattsOutputSum",
    ),
    "solar_input_watts": (
        "solarInputWatts",
        "pv.inputWatts",
        "mppt.inWatts",
        "data.mppt.inWatts",
        "data.params.mppt.inWatts",
    ),
    "grid_input_watts": (
        "gridInputWatts",
        "inv.inputWatts",
        "data.inv.inputWatts",
        "data.params.inv.inputWatts",
    ),
    "ac_output_enabled": (
        "acOutputEnabled",
        "inv.cfgAcEnabled",
        "data.inv.cfgAcEnabled",
        "acEnabled",
    ),
    "dc_output_enabled": (
        "dcOutputEnabled",
        "pd.dcOutState",
        "data.pd.dcOutState",
        "dcEnabled",
    ),
}


# ---------------------------------------------------------------------------
# Pydantic models
# ---------------------------------------------------------------------------


class EcoFlowDevice(BaseModel):
    """A device entry returned by the IoT Open API device-list endpoint.

    ``raw_json`` retains the original payload so we don't lose information
    when the EcoFlow API adds new fields we don't yet care about.
    """

    serial_number: str
    name: str | None = None
    model: str | None = None
    online: bool | None = None
    raw_json: dict[str, Any] = Field(default_factory=dict)


class DeltaStatus(BaseModel):
    """A single normalized telemetry snapshot for one DELTA 3 Plus."""

    serial_number: str
    captured_at: datetime
    battery_percent: float | None = None
    input_watts: float | None = None
    output_watts: float | None = None
    solar_input_watts: float | None = None
    grid_input_watts: float | None = None
    ac_output_enabled: bool | None = None
    dc_output_enabled: bool | None = None
    raw_json: dict[str, Any] = Field(default_factory=dict)

    def missing_fields(self) -> list[str]:
        """Return the names of normalized fields that resolved to ``None``.

        Useful for telling the user that their candidate paths don't yet
        cover the firmware they're talking to.
        """
        return [name for name in CANDIDATE_PATHS if getattr(self, name) is None]


# ---------------------------------------------------------------------------
# Path traversal helpers
# ---------------------------------------------------------------------------


def get_by_path(data: Mapping[str, Any], dotted_path: str) -> Any | None:
    """Walk ``dotted_path`` through nested mappings.

    Returns ``None`` if any segment is missing or if an intermediate node
    isn't a mapping. This is deliberately conservative: a payload like
    ``{"a": [1, 2, 3]}`` queried with ``"a.b"`` should not crash — it
    should return ``None`` so the next candidate path can be tried.
    """
    current: Any = data
    for segment in dotted_path.split("."):
        if not isinstance(current, Mapping):
            return None
        if segment not in current:
            return None
        current = current[segment]
    return current


def first_present(
    data: Mapping[str, Any],
    candidates: Sequence[str],
) -> Any | None:
    """Return the first non-``None`` value found under any candidate path."""
    for path in candidates:
        value = get_by_path(data, path)
        if value is not None:
            return value
    return None


# ---------------------------------------------------------------------------
# Coercion
# ---------------------------------------------------------------------------


def _coerce_float(value: Any) -> float | None:
    """Coerce a value to ``float`` or return ``None`` on failure.

    Accepts numeric strings; rejects dicts, lists, and bare ``True``/
    ``False`` (which Python would otherwise treat as 1.0 / 0.0 — almost
    never what we want for a watts/percent value).
    """
    if value is None or isinstance(value, bool | Mapping | list | tuple):
        return None
    if isinstance(value, int | float):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def _coerce_bool(value: Any) -> bool | None:
    """Coerce a value to ``bool``, accepting 0/1 ints and string variants."""
    if value is None or isinstance(value, Mapping | list | tuple):
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int | float):
        # Anything nonzero is true. EcoFlow seems to use 0/1 in most places.
        return bool(value)
    if isinstance(value, str):
        v = value.strip().lower()
        if v in {"true", "1", "yes", "on"}:
            return True
        if v in {"false", "0", "no", "off", ""}:
            return False
        return None
    return None


# ---------------------------------------------------------------------------
# Normalization
# ---------------------------------------------------------------------------

_FLOAT_FIELDS = (
    "battery_percent",
    "input_watts",
    "output_watts",
    "solar_input_watts",
    "grid_input_watts",
)
_BOOL_FIELDS = (
    "ac_output_enabled",
    "dc_output_enabled",
)


def normalize_status(
    serial_number: str,
    raw: dict[str, Any],
    captured_at: datetime | None = None,
) -> DeltaStatus:
    """Project a raw EcoFlow API payload into a :class:`DeltaStatus`.

    For each field we try the candidate paths in order. The first one that
    yields a value coercible to the field's target type wins; otherwise
    the field is left as ``None``. The raw payload is preserved on the
    model so we never destroy information.

    ``captured_at`` defaults to "now in UTC". We never use naive datetimes
    anywhere in this codebase.
    """
    if captured_at is None:
        captured_at = datetime.now(UTC)

    fields: dict[str, Any] = {
        "serial_number": serial_number,
        "captured_at": captured_at,
        "raw_json": raw,
    }

    for field in _FLOAT_FIELDS:
        fields[field] = _resolve(raw, CANDIDATE_PATHS[field], _coerce_float)

    for field in _BOOL_FIELDS:
        fields[field] = _resolve(raw, CANDIDATE_PATHS[field], _coerce_bool)

    return DeltaStatus(**fields)


def _resolve(
    raw: Mapping[str, Any],
    candidates: Sequence[str],
    coerce: Any,
) -> Any:
    """Try each candidate path in turn, applying ``coerce`` and skipping failures.

    This is subtler than ``first_present`` + coerce because a path might
    *resolve* to a value (e.g. a dict) that simply can't be coerced — in
    that case we want to fall through to the next candidate, not bail out.
    """
    for path in candidates:
        value = get_by_path(raw, path)
        if value is None:
            continue
        coerced = coerce(value)
        if coerced is not None:
            return coerced
    return None
