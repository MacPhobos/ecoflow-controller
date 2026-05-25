"""Decode pipeline for the EcoFlow MQTT telemetry envelope (DELTA 3 Plus).

The EcoFlow mobile-app cloud MQTT broker publishes binary protobuf payloads
on ``/app/device/property/<SN>``. Each payload is a ``HeaderMessage``
containing **one or more** ``Header`` entries. Each ``Header`` carries:

* ``cmd_func`` and ``cmd_id`` — together identify the inner message type.
* ``pdata`` — the wire-encoded inner message, which we ``ParseFromString``
  into the appropriate generated protobuf class.
* ``seq`` and ``enc_type`` — used by the (rare) XOR-encryption path.

Routing table (D361 series, mirrors ``protoMsg`` in upstream
``ef_delta3plus_data.js`` at the pinned commit; see
``proto/delta3plus.proto`` for the SHA):

==========  ========  ===============================
cmd_func    cmd_id    Inner message type
==========  ========  ===============================
254         21        ``DisplayPropertyUpload``
254         22        ``RuntimePropertyUpload``
32          50        ``BMSHeartBeatReport``
32          2         ``CMSHeartBeatReport``
==========  ========  ===============================

Anything outside the table is logged at ``DEBUG`` level and skipped — we
don't crash on unknowns, because EcoFlow firmware updates regularly add
new sub-messages we don't care about for telemetry.

Unit conversion: in ``RuntimePropertyUpload``, fields ``bms_min_cell_vol``
(field 256) and ``bms_max_cell_vol`` (field 257) are millivolts. The
upstream JS code multiplies by 0.001 before exposing them; we do the same
at decode time so downstream callers always see volts.

Encryption: per upstream, when ``enc_type == 1 AND src != 32`` the
``pdata`` bytes are XOR'd byte-by-byte with ``seq & 0xFF``. Unsolicited
telemetry on ``/app/device/property/<SN>`` does NOT use this path in
practice, but we implement it so future encrypted messages don't fail
silently.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import Any, cast

# The generated _pb2 modules are excluded from pyright per pyproject.toml
# (they have many partially-unknown types from protobuf internals).
# Pyright still resolves attribute access on the imported module objects
# eagerly even when the source file is excluded, so we cast through Any
# at the module boundary. The runtime behavior is identical.
from .proto import delta3plus_pb2 as _delta3plus_pb2_mod
from .proto import envelope_pb2 as _envelope_pb2_mod

delta3plus_pb2: Any = cast(Any, _delta3plus_pb2_mod)
envelope_pb2: Any = cast(Any, _envelope_pb2_mod)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Routing table
# ---------------------------------------------------------------------------

# Maps (cmd_func, cmd_id) -> (proto class, human-readable type name).
# Kept as a module-level dict so tests can inspect it directly.
_ROUTING: dict[tuple[int, int], tuple[type, str]] = {
    (254, 21): (delta3plus_pb2.DisplayPropertyUpload, "DisplayPropertyUpload"),
    (254, 22): (delta3plus_pb2.RuntimePropertyUpload, "RuntimePropertyUpload"),
    (32, 50): (delta3plus_pb2.BMSHeartBeatReport, "BMSHeartBeatReport"),
    (32, 2): (delta3plus_pb2.CMSHeartBeatReport, "CMSHeartBeatReport"),
}


# Fields inside RuntimePropertyUpload that arrive in millivolts and should
# be exposed as volts. Kept as a set for O(1) lookup and so callers can
# audit / extend it if EcoFlow adds new mV fields.
_MV_TO_V_FIELDS_RUNTIME: frozenset[str] = frozenset(
    {
        "bms_min_cell_vol",
        "bms_max_cell_vol",
    }
)


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DecodedMessage:
    """One inner message extracted from an MQTT envelope.

    Frozen so callers can safely use these as dict keys or stash them in
    sets if they want to deduplicate by ``(cmd_func, cmd_id, seq)``.
    """

    cmd_func: int
    cmd_id: int
    type_name: str
    fields: dict[str, Any] = field(default_factory=dict)

    # Pass-through metadata callers may want to log/correlate. Optional so
    # they don't force a particular envelope shape on direct constructors.
    seq: int | None = None
    src: int | None = None
    device_sn: str | None = None


# Constants for the `latestQuotas` request envelope. These values come
# directly from upstream — see ``lib/dict_data/ef_delta3plus_data.js`` in
# foxthefox/ioBroker.ecoflow-mqtt at the pinned commit (function
# ``prepareProtoCmd``, the ``state === 'latestQuotas'`` branch). The
# upstream payload is:
#
#     muster = { header: { src: 32, dest: 32, seq: Date.now(), from: 'ios' } }
#
# encoded against the ``setMessage`` proto. ``setMessage`` is structurally
# identical to our ``HeaderMessage`` for the single-header case (proto3
# ``repeated`` and ``optional`` use the same wire encoding for a single
# occurrence at the same tag), so encoding a one-element ``HeaderMessage``
# produces byte-identical output to upstream.
#
# Critically: no ``cmd_func``, no ``cmd_id``, no ``pdata``. The broker
# treats this lone four-field header as a "send me your full snapshot"
# request and replies on ``/app/<userId>/<SN>/thing/property/get_reply``.
_LATEST_QUOTAS_SRC = 32
_LATEST_QUOTAS_DEST = 32
_LATEST_QUOTAS_FROM = "ios"


def encode_latest_quotas_request(seq: int | None = None) -> bytes:
    """Build the wire bytes for a DELTA 3 Plus ``latestQuotas`` request.

    The returned bytes are a protobuf-serialized :class:`HeaderMessage`
    containing exactly one :class:`Header` with ``src=32, dest=32,
    seq=<now_ms>, from='ios'``. Publishing these bytes on the device's
    ``/app/<userId>/<SN>/thing/property/get`` topic causes the EcoFlow
    cloud to push a full state snapshot back on the matching
    ``/get_reply`` topic.

    Parameters
    ----------
    seq:
        Sequence number. Defaults to the current time in milliseconds
        (matching the upstream ``Date.now()`` convention). Pass a fixed
        value in tests so the encoding is deterministic.

    Returns
    -------
    bytes
        Wire-format bytes ready to publish.
    """
    if seq is None:
        seq = int(time.time() * 1000)
    # `seq` is an int32 on the wire. Upstream uses ``Date.now()`` (a 13-digit
    # ms timestamp) and relies on protobufjs to truncate; Python's protobuf
    # raises on overflow, so we mask explicitly. Masking to 31 bits keeps
    # the value positive (avoids sign-extension surprises on the broker).
    seq = seq & 0x7FFFFFFF

    envelope = envelope_pb2.HeaderMessage()
    header = envelope.header.add()
    header.src = _LATEST_QUOTAS_SRC
    header.dest = _LATEST_QUOTAS_DEST
    header.seq = seq
    # Field name in our .proto is `from` (the upstream JS string is also
    # `'from'`); protobuf maps that to a Python attribute identically.
    setattr(header, "from", _LATEST_QUOTAS_FROM)
    return envelope.SerializeToString()


def decode_envelope(payload: bytes) -> list[DecodedMessage]:
    """Parse an MQTT envelope and decode every routable inner message.

    Returns a list (possibly empty) of :class:`DecodedMessage`. Headers
    whose ``(cmd_func, cmd_id)`` is not in the routing table are logged at
    DEBUG and skipped. Headers whose inner payload fails to ParseFromString
    are also logged at DEBUG and skipped — we never raise on partial decode
    failures, because we'd rather emit *some* telemetry than none.

    Parameters
    ----------
    payload:
        Raw bytes received on ``/app/device/property/<SN>``. Must be a
        protobuf-serialized ``HeaderMessage``.

    Raises
    ------
    ValueError
        If ``payload`` cannot be parsed as a ``HeaderMessage`` at all.
        Per-header failures do *not* raise — see above.
    """
    envelope = envelope_pb2.HeaderMessage()
    try:
        envelope.ParseFromString(payload)
    except Exception as exc:  # protobuf raises DecodeError, subclass of Exception
        # Wrap so callers can catch ValueError without depending on
        # google.protobuf internals.
        raise ValueError(f"failed to parse MQTT envelope: {exc}") from exc

    decoded: list[DecodedMessage] = []
    for header in envelope.header:
        result = _decode_header(header)
        if result is not None:
            decoded.append(result)
    return decoded


# ---------------------------------------------------------------------------
# Internals
# ---------------------------------------------------------------------------


def _decode_header(header: Any) -> DecodedMessage | None:
    """Dispatch a single ``Header`` to its inner message type."""
    cmd_func = int(header.cmd_func)
    cmd_id = int(header.cmd_id)

    route = _ROUTING.get((cmd_func, cmd_id))
    if route is None:
        logger.debug(
            "skipping unknown EcoFlow MQTT message: cmd_func=%s cmd_id=%s",
            cmd_func,
            cmd_id,
        )
        return None

    proto_cls, type_name = route
    pdata = _maybe_decrypt(
        bytes(header.pdata), int(header.enc_type), int(header.seq), int(header.src)
    )

    inner = proto_cls()
    try:
        inner.ParseFromString(pdata)
    except Exception as exc:  # protobuf DecodeError ancestry varies
        logger.debug(
            "failed to parse %s pdata (cmd_func=%s cmd_id=%s): %s",
            type_name,
            cmd_func,
            cmd_id,
            exc,
        )
        return None

    fields = _message_to_dict(inner)

    if type_name == "RuntimePropertyUpload":
        _apply_mv_to_v(fields, _MV_TO_V_FIELDS_RUNTIME)

    return DecodedMessage(
        cmd_func=cmd_func,
        cmd_id=cmd_id,
        type_name=type_name,
        fields=fields,
        seq=int(header.seq) if header.HasField("seq") else None,
        src=int(header.src) if header.HasField("src") else None,
        device_sn=str(header.device_sn) if header.HasField("device_sn") else None,
    )


def _maybe_decrypt(pdata: bytes, enc_type: int, seq: int, src: int) -> bytes:
    """Apply the EcoFlow XOR-decrypt fallback if the header asks for it.

    Per the upstream JS implementation, the criterion is
    ``enc_type == 1 AND src != 32``. The XOR key is ``seq & 0xFF`` and
    is applied byte-by-byte across the whole pdata buffer.

    In practice unsolicited telemetry on ``/app/device/property/<SN>``
    arrives with ``enc_type == 0`` (verified against the upstream fixture)
    so this branch is exercised via unit tests rather than production
    traffic — but if EcoFlow ever flips a feature flag, having the path
    in place keeps us decoding instead of silently dropping messages.
    """
    if enc_type != 1 or src == 32:
        return pdata
    key = seq & 0xFF
    if key == 0:
        # XOR with 0 is a no-op; avoid allocating a new buffer.
        return pdata
    return bytes(b ^ key for b in pdata)


def _message_to_dict(message: Any) -> dict[str, Any]:
    """Convert a protobuf message to a plain Python dict.

    We use ``MessageToDict`` with snake_case field names so the dict keys
    match the ``.proto`` definitions exactly (and the upstream JS adapter).
    ``including_default_value_fields=False`` (the default) means scalars
    left at their default value don't show up; combined with ``proto3``'s
    explicit-presence ``optional`` keyword we used, this gives us the
    "field was actually set on the wire" semantics we want for telemetry.
    """
    # Imported lazily to keep the import graph tight if a future test
    # mocks ``_message_to_dict`` directly.
    from google.protobuf.json_format import MessageToDict

    return MessageToDict(message, preserving_proto_field_name=True)


def _apply_mv_to_v(fields: dict[str, Any], mv_keys: frozenset[str]) -> None:
    """Mutate ``fields`` in place: divide each ``mv_keys`` value by 1000.

    Values are coerced through ``float`` so callers don't have to worry
    about whether the protobuf-emitted scalar was an int or already a
    float. Keys not present in ``fields`` are silently ignored.
    """
    for key in mv_keys:
        if key in fields:
            try:
                fields[key] = float(fields[key]) * 0.001
            except (TypeError, ValueError):
                # If a future firmware ever sends a non-numeric value
                # here, keep it untouched rather than corrupting it.
                logger.debug("mV->V conversion skipped for %s=%r", key, fields[key])
