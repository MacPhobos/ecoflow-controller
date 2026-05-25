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

Anything outside the table is surfaced as a synthetic
:class:`DecodedMessage` with ``type_name='UnroutableHeader'`` — we
don't crash on unknowns, because EcoFlow firmware updates regularly add
new sub-messages we don't care about for telemetry, AND because the
EcoFlow broker has a documented "ACK-only" response shape (a Header
with ``cmd_func=0, cmd_id=0`` and effectively no payload) that we
specifically want to detect downstream. See
:meth:`DecodedMessage.is_cloud_ack`.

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


# Sentinel type name for headers whose (cmd_func, cmd_id) is not in
# _ROUTING. Surfaced rather than silently dropped so the CLI can render
# them in --debug mode and the timeout-diagnostic path can distinguish
# "broker is silent" from "broker is acking but device is idle".
_UNROUTABLE_TYPE_NAME = "UnroutableHeader"


@dataclass(frozen=True)
class DecodedMessage:
    """One inner message extracted from an MQTT envelope.

    Frozen so callers can safely use these as dict keys or stash them in
    sets if they want to deduplicate by ``(cmd_func, cmd_id, seq)``.

    For routed messages, ``fields`` contains the protobuf-decoded inner
    payload. For unroutable messages (``type_name='UnroutableHeader'``),
    ``fields`` instead contains every populated Header field — the inner
    pdata (if any) is left unparsed because we don't know its schema.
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

    # Hex-rendered raw pdata bytes (for UnroutableHeader). Computed lazily
    # at decode time only when ``include_raw_payload_hex=True`` is passed
    # to :func:`decode_envelope`; otherwise None. Kept as a string so the
    # frozen dataclass remains hashable without forcing a bytes-to-tuple
    # conversion at every construction site.
    raw_payload_hex: str | None = None

    def is_cloud_ack(self) -> bool:
        """Return True if this message is the EcoFlow broker's minimal ACK.

        Empirically the broker responds to a ``latestQuotas`` request
        against an *idle* device with a 7-byte envelope: one Header whose
        only populated field is ``seq``. ``cmd_func`` and ``cmd_id`` are
        absent (which the protobuf binding surfaces as their default
        value, 0). No pdata, no src/dest, no device_sn — just a sequence
        echo.

        Detection rule: this is an UnroutableHeader, cmd_func and cmd_id
        are both zero, and the populated-fields dict contains only the
        ``seq`` key. We intentionally don't pin on byte-length because
        the protobuf wire encoding of a Header-with-only-seq isn't always
        exactly 7 bytes — large seq values varint-encode to more bytes,
        and HeaderMessage adds 2 bytes of framing — but the field shape
        is invariant.
        """
        if self.type_name != _UNROUTABLE_TYPE_NAME:
            return False
        if self.cmd_func != 0 or self.cmd_id != 0:
            return False
        # Allow seq to be present-or-absent; both shapes are observed in
        # the wild. The discriminating signal is that NO field other than
        # seq is populated.
        non_seq_keys = set(self.fields.keys()) - {"seq"}
        return not non_seq_keys

    @property
    def cloud_code(self) -> str | None:
        """Return the Header ``code`` field if present, else None.

        ``code`` is ``optional string`` at field 22 in envelope.proto.
        The EcoFlow broker uses it to communicate cloud-side status:
        ``'-2'`` means "device offline cloud-side" (see
        :meth:`is_device_offline`). Other values have been observed but
        their meanings aren't documented upstream. Exposed as a property
        rather than a top-level dataclass attribute because the frozen
        dataclass already accepts it via the ``fields`` dict at
        construction time and we don't want to break existing callers.
        """
        value = self.fields.get("code")
        return str(value) if value is not None else None

    def is_device_offline(self) -> bool:
        """Return True if the broker reports the device offline (code=-2).

        Upstream rule (``ecoflow_utils.js`` lines 318-322, pinned commit):
        when a Header carries ``code == '-2'``, the device is offline
        cloud-side and the broker has no fresh telemetry to forward.
        Upstream has zero recovery logic — they just label the device
        offline and keep polling. We surface the predicate so the CLI's
        timeout-diagnostic path can render a clear "device offline"
        message rather than a generic UnroutableHeader dump.

        ``code`` is a STRING on the wire (per envelope.proto field 22 and
        the upstream comparison ``msgobj.header[i].code == '-2'``), so we
        compare against the string ``'-2'`` exactly — not the integer -2.
        """
        return self.cloud_code == "-2"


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
    # ``seq`` is an int32 on the wire (per ``envelope.proto`` field 14 and
    # the upstream ``setHeader`` definition). Upstream uses ``Date.now()``
    # (a 13-digit ms timestamp) and relies on protobufjs to silently wrap
    # to signed int32 on overflow. Python's protobuf raises on overflow,
    # so we replicate the JS behavior explicitly: mask to 32 bits, then
    # interpret the result as a SIGNED int32. This means roughly half of
    # all wall-clock timestamps will produce a negative seq on the wire,
    # which matches what upstream actually sends.
    raw = seq & 0xFFFFFFFF
    seq = raw - 0x100000000 if raw >= 0x80000000 else raw

    envelope = envelope_pb2.HeaderMessage()
    header = envelope.header.add()
    header.src = _LATEST_QUOTAS_SRC
    header.dest = _LATEST_QUOTAS_DEST
    header.seq = seq
    # Field name in our .proto is `from` (the upstream JS string is also
    # `'from'`); protobuf maps that to a Python attribute identically.
    setattr(header, "from", _LATEST_QUOTAS_FROM)
    return envelope.SerializeToString()


def decode_envelope(
    payload: bytes,
    *,
    include_raw_payload_hex: bool = False,
) -> list[DecodedMessage]:
    """Parse an MQTT envelope and decode every inner message.

    Returns a list (possibly empty) of :class:`DecodedMessage`. Headers
    whose ``(cmd_func, cmd_id)`` is not in the routing table are surfaced
    as ``DecodedMessage(type_name='UnroutableHeader', ...)`` with their
    populated Header fields exposed in ``fields`` — they are *not*
    silently dropped. Headers whose inner payload fails to ParseFromString
    are logged at DEBUG and skipped — we never raise on partial decode
    failures, because we'd rather emit *some* telemetry than none.

    Parameters
    ----------
    payload:
        Raw bytes received on ``/app/device/property/<SN>``. Must be a
        protobuf-serialized ``HeaderMessage``.
    include_raw_payload_hex:
        When ``True``, populate :attr:`DecodedMessage.raw_payload_hex`
        for unroutable headers with the hex-encoded ``pdata`` bytes. Lazy
        opt-in because hex-encoding is wasted CPU + memory in the
        common case where the caller just wants the routed telemetry.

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
        result = _decode_header(header, include_raw_payload_hex=include_raw_payload_hex)
        if result is not None:
            decoded.append(result)
    return decoded


# ---------------------------------------------------------------------------
# Internals
# ---------------------------------------------------------------------------


def _decode_header(
    header: Any,
    *,
    include_raw_payload_hex: bool = False,
) -> DecodedMessage | None:
    """Dispatch a single ``Header`` to its inner message type.

    Headers whose ``(cmd_func, cmd_id)`` is in the routing table return a
    fully-decoded :class:`DecodedMessage`. Headers that aren't return a
    synthetic :class:`DecodedMessage` with ``type_name='UnroutableHeader'``
    so the caller can introspect (and, importantly, distinguish them from
    "no message at all" in the timeout-diagnostic path).
    """
    cmd_func = int(header.cmd_func)
    cmd_id = int(header.cmd_id)

    route = _ROUTING.get((cmd_func, cmd_id))
    if route is None:
        # Surface as UnroutableHeader rather than dropping. We log at
        # DEBUG (still useful in --debug mode) AND return a sentinel so
        # the CLI's timeout-diagnostic path can count these and detect
        # the cloud-ACK-only failure mode.
        logger.debug(
            "unroutable EcoFlow MQTT header: cmd_func=%s cmd_id=%s",
            cmd_func,
            cmd_id,
        )
        return _build_unroutable_message(
            header,
            cmd_func,
            cmd_id,
            include_raw_payload_hex=include_raw_payload_hex,
        )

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


# Header fields that are *routing metadata*, not "user-visible" payload.
# When we surface an UnroutableHeader, we still expose seq/src/dest/etc
# inside the ``fields`` dict so a curious user can see them in --debug,
# but cmd_func and cmd_id are already redundant with the top-level
# attributes of DecodedMessage and would just add noise.
_HEADER_FIELDS_TO_HIDE: frozenset[str] = frozenset({"cmd_func", "cmd_id"})

# Header field of type `bytes` that we *never* want to inline into the
# fields dict (it's binary, often long, and the hex form is available via
# raw_payload_hex when the caller asks for it).
_HEADER_BYTES_FIELDS: frozenset[str] = frozenset({"pdata"})


def _build_unroutable_message(
    header: Any,
    cmd_func: int,
    cmd_id: int,
    *,
    include_raw_payload_hex: bool,
) -> DecodedMessage:
    """Construct a DecodedMessage describing an unroutable header.

    Walks the header's ListFields() to find every field that was
    actually populated on the wire (proto3 ``optional`` semantics).
    This gives us a generic, schema-agnostic dump that works whether
    the broker sends us a 7-byte ACK or a brand-new unknown sub-message
    we haven't routed yet.
    """
    populated: dict[str, Any] = {}
    raw_payload_hex: str | None = None

    # ListFields() returns [(FieldDescriptor, value), ...] for every
    # field that was actually set on the wire. This is the canonical
    # protobuf-Python idiom for "what did the sender actually populate?"
    # and works without us hard-coding the field list.
    for descriptor, value in header.ListFields():
        name = descriptor.name
        if name in _HEADER_FIELDS_TO_HIDE:
            continue
        if name in _HEADER_BYTES_FIELDS:
            # Bytes fields get their own hex slot — don't shove raw
            # bytes into the user-visible dict.
            if include_raw_payload_hex:
                raw_payload_hex = bytes(value).hex()
            continue
        populated[name] = value

    return DecodedMessage(
        cmd_func=cmd_func,
        cmd_id=cmd_id,
        type_name=_UNROUTABLE_TYPE_NAME,
        fields=populated,
        seq=int(header.seq) if header.HasField("seq") else None,
        src=int(header.src) if header.HasField("src") else None,
        device_sn=str(header.device_sn) if header.HasField("device_sn") else None,
        raw_payload_hex=raw_payload_hex,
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
