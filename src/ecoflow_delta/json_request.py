"""JSON-encoded ``latestQuotas`` request + reply for DELTA 3 Plus (D361).

The EcoFlow consumer-app MQTT broker accepts two parallel envelope
formats on ``/app/<userId>/<SN>/thing/property/get``:

* Protobuf — the format we shipped first, mirroring upstream's
  ``setMessage`` shape (see :mod:`ecoflow_delta.mqtt_decode`). The
  regular ``DELTA_3`` class in tolwi's hassio-ecoflow-cloud overrides
  ``get_quota_message`` to produce protobuf
  (``custom_components/ecoflow_cloud/devices/internal/delta3.py:539-549``).

* JSON — a UTF-8 JSON object with five keys (``from``, ``id``,
  ``version``, ``moduleType``, ``operateType``, ``params``).

The crucial asymmetry: the **DELTA_PRO_3** (D361 / DELTA 3 Plus) class
in tolwi does **not** override ``get_quota_message``, so it inherits the
JSON default from ``BaseInternalDevice.get_quota_message`` at
``custom_components/ecoflow_cloud/devices/__init__.py:203-211``. This
strongly suggests the cloud's activation signal for the D361 fires on
the JSON wire shape specifically — sending protobuf to a D361 may yield
the ``code=-2`` (device offline) response we've been chasing in our
``mqtt-status`` diagnostics even when the device is reachable.

This module therefore exposes:

* :func:`encode_json_quota_request` — produces wire-bytes for the JSON
  shape, byte-compatible with what tolwi sends.
* :func:`decode_json_get_reply` — parses the matching JSON reply that
  arrives on ``/app/<userId>/<SN>/thing/property/get_reply``.

The protobuf path remains untouched in :mod:`ecoflow_delta.mqtt_decode`;
``mqtt_client.stream_telemetry`` chooses between the two via its
``request_format`` parameter.
"""

from __future__ import annotations

import json
import logging
import random
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Sequence number generation
# ---------------------------------------------------------------------------

# Tolwi's sequence space: ``999900000 + random.randint(10000, 99999)`` in
# ``api/message.py::Message.gen_seq()`` — a 9-digit integer starting with
# ``99991``-``99999``. We mirror the *span* (~100M values) but pin the
# floor/ceiling directly so tests stay deterministic when the upstream
# helper is monkeypatched. The exact bounds match what the spec for this
# iteration calls out (``random.randint(999900000, 999999999)``).
_SEQ_MIN = 999_900_000
_SEQ_MAX = 999_999_999


def _gen_seq() -> int:
    """Return a fresh sequence number in tolwi's range.

    Factored out so tests can monkeypatch ``random.randint`` at the
    module level if they need determinism without going through the
    public ``seq=`` parameter.
    """
    return random.randint(_SEQ_MIN, _SEQ_MAX)


# ---------------------------------------------------------------------------
# Encoder
# ---------------------------------------------------------------------------

# Constants for the JSON ``latestQuotas`` request. Names match the keys
# tolwi emits in ``api/message.py::JSONMessage.prepare_payload`` plus the
# ``BaseInternalDevice.get_quota_message`` overlay. Kept as module-level
# constants so the test suite can assert on the literal values without
# duplicating them.
_FROM_VALUE = "HomeAssistant"
_VERSION_VALUE = "1.1"
_MODULE_TYPE_VALUE = 0
_OPERATE_TYPE_VALUE = "latestQuotas"


def encode_json_quota_request(seq: int | None = None) -> bytes:
    """Build the wire bytes for a DELTA 3 Plus JSON ``latestQuotas`` request.

    The returned bytes are UTF-8 JSON in the exact key order tolwi emits
    when ``BaseInternalDevice.get_quota_message`` is serialized by
    ``JSONMessage.to_mqtt_payload``:

    .. code-block:: json

        {"from":"HomeAssistant","id":"999912345","version":"1.1",
         "moduleType":0,"operateType":"latestQuotas","params":{}}

    Key order matters: brokers and downstream consumers occasionally key
    off string-level invariants (logging, hash dedup), and we want to be
    byte-compatible with the working tolwi implementation. ``json.dumps``
    on the dict literal below preserves Python 3.7+ insertion order so a
    plain ``dumps`` of the dict produces the right bytes.

    Parameters
    ----------
    seq:
        Optional sequence number. Defaults to a random integer in
        ``[999_900_000, 999_999_999]`` (tolwi's range — see
        ``api/message.py::Message.gen_seq``). Pass an explicit value in
        tests to make encoding deterministic. The value is rendered as
        a JSON **string** (not number) to match tolwi's
        ``"id": str(gen_seq())`` formatting.

    Returns
    -------
    bytes
        UTF-8 JSON wire bytes ready to publish, with no trailing newline
        and no whitespace between separators.
    """
    if seq is None:
        seq = _gen_seq()

    # Dict literal with insertion-order = wire-order. ``id`` is a STRING
    # per tolwi's ``"id": str(Message.gen_seq())`` — a numeric int here
    # would be a wire mismatch the broker MAY tolerate but we have no
    # reason to risk.
    payload: dict[str, Any] = {
        "from": _FROM_VALUE,
        "id": str(seq),
        "version": _VERSION_VALUE,
        "moduleType": _MODULE_TYPE_VALUE,
        "operateType": _OPERATE_TYPE_VALUE,
        "params": {},
    }

    # ``separators=(",", ":")`` matches Python's default ``json.dumps``
    # output for a dict with no nested whitespace settings AND eliminates
    # the space after colons that ``json.dumps`` would otherwise add. The
    # latter ensures our output matches the compact form tolwi produces
    # via ``json.dumps(...)`` (the default in Python 3.x is already
    # ``(', ', ': ')`` — we pin compact explicitly so a future Python
    # default change doesn't silently shift wire bytes).
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


# ---------------------------------------------------------------------------
# Decoder
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DecodedJsonReply:
    """One decoded JSON reply from the ``get_reply`` topic.

    Frozen so callers can use these as dict/set members. Fields mirror
    the shape tolwi's ``BaseInternalDevice._prepare_data_get_reply_topic``
    inspects (``operateType``, ``data.online``, the ``quotaMap`` inside
    ``data``). We expose them as a small typed dataclass rather than the
    raw JSON so downstream code can branch on ``is_offline`` without
    re-implementing the offline rule.
    """

    operate_type: str
    online: int | None
    data: dict[str, Any] | None
    version: str | None
    id: str | None
    is_offline: bool


def decode_json_get_reply(payload: bytes) -> DecodedJsonReply | None:
    """Parse a JSON ``get_reply`` envelope.

    Returns
    -------
    DecodedJsonReply
        Successful parse. ``is_offline`` reflects the upstream rule from
        ``BaseInternalDevice._prepare_data_get_reply_topic``: when the
        envelope's ``data.online`` is anything other than the integer
        ``1``, the cloud is telling us the device is offline and the
        payload carries no usable telemetry.
    None
        ``payload`` is not valid JSON (the protobuf branch in the caller
        will pick it up). This is the "try JSON first, fall through to
        protobuf" fast path — we never raise on parse failure because
        the caller is intentionally probing both decoders.

    Notes
    -----
    Tolwi's reply shape (``BaseInternalDevice._prepare_data_get_reply_topic``,
    ``custom_components/ecoflow_cloud/devices/__init__.py:189-201``):

    .. code-block:: json

        {
            "version": "1.1",
            "id": "999912345",
            "operateType": "latestQuotas",
            "data": {
                "online": 1,
                "quotaMap": { "pd.soc": 87, ... }
            }
        }

    When ``online != 1``, tolwi returns ``PreparedData(False, None, data)``
    and the device is treated as offline. We replicate that with the
    ``is_offline`` flag so the caller doesn't need to re-derive it.
    """
    # Step 1: fast UTF-8 + JSON parse. We accept bytes, bytearray, str.
    # The caller is the MQTT message loop, which feeds us bytes; tests
    # may pass str.
    try:
        if isinstance(payload, bytes | bytearray):
            text = bytes(payload).decode("utf-8")
        else:
            text = str(payload)
        parsed = json.loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError):
        # Not JSON — caller will try protobuf next. Logged at DEBUG so
        # --debug mode shows it but normal runs stay quiet.
        logger.debug("payload did not parse as JSON (len=%d)", len(payload))
        return None

    if not isinstance(parsed, dict):
        # Valid JSON but the top level isn't an object (e.g. a bare
        # number or list). Treat the same as "not our shape" so the
        # caller can fall through to protobuf.
        logger.debug("JSON payload was not a dict (type=%s)", type(parsed).__name__)
        return None

    operate_type_raw = parsed.get("operateType")
    operate_type = str(operate_type_raw) if operate_type_raw is not None else ""

    data_raw = parsed.get("data")
    data = data_raw if isinstance(data_raw, dict) else None

    # online is upstream's documented offline marker. Coerce defensively:
    # the wire shape is ``"online": 1`` (int) but ``int(some_bool_or_str)``
    # would also work, matching tolwi's
    # ``int(cast(bool | int | str, message_data["online"]))`` coercion at
    # devices/__init__.py:196.
    online: int | None = None
    if data is not None and "online" in data:
        try:
            online = int(data["online"])
        except (TypeError, ValueError):
            logger.debug("data.online was not coercible to int: %r", data.get("online"))
            online = None

    # Offline rule: per tolwi line 197, ``online == 1`` means online.
    # Anything else (0, missing, non-numeric) means offline. We treat
    # ``data is None`` (no data object at all) as offline as well — that
    # shape has been observed for malformed-but-parseable replies and
    # there's no telemetry to surface there either.
    is_offline = online != 1

    version_raw = parsed.get("version")
    version = str(version_raw) if version_raw is not None else None

    id_raw = parsed.get("id")
    # tolwi's reply matches the request's id verbatim; it's a string on
    # the wire. Coerce defensively in case a future firmware sends an
    # int here.
    id_str = str(id_raw) if id_raw is not None else None

    return DecodedJsonReply(
        operate_type=operate_type,
        online=online,
        data=data,
        version=version,
        id=id_str,
        is_offline=is_offline,
    )
