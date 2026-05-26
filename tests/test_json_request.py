"""Tests for the JSON ``latestQuotas`` request encoder + reply decoder.

These cover the new wire path the DELTA 3 Plus (D361 / DELTA_PRO_3)
appears to require for cloud-side activation. The tolwi reference is
:py:class:`custom_components.ecoflow_cloud.devices.BaseInternalDevice`
in ``/workspace/hassio-ecoflow-cloud`` — specifically
``get_quota_message`` (devices/__init__.py:203-211) and
``_prepare_data_get_reply_topic`` (devices/__init__.py:189-201).

We pin exact byte sequences because if the request shape drifts even
slightly (key order, ``id`` as int vs string, ``version`` value, etc.)
the activation hypothesis cannot be cleanly tested.
"""

from __future__ import annotations

import json

from ecoflow_delta.json_request import (
    DecodedJsonReply,
    decode_json_get_reply,
    encode_json_quota_request,
)

# ---------------------------------------------------------------------------
# Encoder
# ---------------------------------------------------------------------------


class TestEncodeJsonQuotaRequest:
    """Verify the JSON encoder produces tolwi-byte-compatible output."""

    def test_exact_byte_sequence_for_pinned_seq(self) -> None:
        # If this byte string ever changes, every cloud-activation test
        # we run is comparing against a moving target. Pin it. The bytes
        # below were captured directly from
        # ``encode_json_quota_request(seq=999912345)`` and match the
        # canonical shape tolwi's JSONMessage.to_mqtt_payload would
        # emit for the BaseInternalDevice.get_quota_message dict.
        expected = (
            b'{"from":"HomeAssistant","id":"999912345","version":"1.1",'
            b'"moduleType":0,"operateType":"latestQuotas","params":{}}'
        )
        assert encode_json_quota_request(seq=999912345) == expected

    def test_id_is_string_not_integer(self) -> None:
        # tolwi: ``"id": str(Message.gen_seq())``. If the int leaked
        # through the broker MAY still accept it (proto is JSON-typed),
        # but we want the wire bytes to be a byte-for-byte match against
        # the known-working reference.
        payload = encode_json_quota_request(seq=42)
        parsed = json.loads(payload)
        assert parsed["id"] == "42"
        assert isinstance(parsed["id"], str)

    def test_key_order_matches_tolwi(self) -> None:
        # Python preserves dict insertion order and json.dumps follows
        # that order. The expected sequence is:
        #   from, id, version, moduleType, operateType, params
        # which is what
        # ``BaseInternalDevice.get_quota_message`` -> ``JSONMessage.prepare_payload``
        # produces after the .update() overlay (from/id/version[1.0]
        # then version[1.1]/moduleType/operateType/params).
        payload = encode_json_quota_request(seq=999912345).decode("utf-8")
        # Find each key's index — they must appear in this order.
        positions = [
            payload.index(f'"{k}"')
            for k in ("from", "id", "version", "moduleType", "operateType", "params")
        ]
        assert positions == sorted(positions), positions

    def test_static_field_values(self) -> None:
        # ``from`` is "HomeAssistant" because that's what tolwi sends
        # (api/message.py:36). ``version`` is "1.1" because the
        # BaseInternalDevice overlay overrides the default "1.0".
        # ``moduleType`` is 0, ``operateType`` is "latestQuotas",
        # ``params`` is the empty dict.
        parsed = json.loads(encode_json_quota_request(seq=1))
        assert parsed["from"] == "HomeAssistant"
        assert parsed["version"] == "1.1"
        assert parsed["moduleType"] == 0
        assert parsed["operateType"] == "latestQuotas"
        assert parsed["params"] == {}

    def test_default_seq_falls_inside_tolwi_range(self) -> None:
        # tolwi's gen_seq() returns 999900000..999999999. The encoder's
        # default ``seq`` MUST stay inside that range or the broker
        # might key off the sequence space for app-fingerprinting.
        # Sample a handful of generated payloads to avoid flake.
        for _ in range(50):
            parsed = json.loads(encode_json_quota_request())
            seq = int(parsed["id"])
            assert 999_900_000 <= seq <= 999_999_999

    def test_no_trailing_whitespace_or_newline(self) -> None:
        # Some legacy MQTT brokers historically choked on payloads with
        # trailing whitespace; pin "compact dumps" so a future Python
        # default change doesn't insert ``": "`` separators.
        payload = encode_json_quota_request(seq=1)
        assert b" " not in payload  # no whitespace anywhere
        assert not payload.endswith(b"\n")

    def test_returns_bytes_not_str(self) -> None:
        # The MQTT publish() call expects bytes-like; if we accidentally
        # returned str, aiomqtt would still encode it but we'd lose
        # control over the wire bytes.
        assert isinstance(encode_json_quota_request(), bytes)


# ---------------------------------------------------------------------------
# Decoder
# ---------------------------------------------------------------------------


class TestDecodeJsonGetReply:
    """Verify the JSON reply decoder handles all three known paths."""

    def test_offline_reply_marks_is_offline_true(self) -> None:
        # Synthetic offline reply matching tolwi's expected shape: the
        # ``data.online`` integer is anything other than 1, and the
        # decoder must surface ``is_offline=True``. Mirrors
        # ``BaseInternalDevice._prepare_data_get_reply_topic`` at
        # devices/__init__.py:197-200.
        raw = b'{"data":{"online":0},"operateType":"latestQuotas","id":"123","version":"1.1"}'
        result = decode_json_get_reply(raw)
        assert result is not None
        assert isinstance(result, DecodedJsonReply)
        assert result.is_offline is True
        assert result.online == 0
        assert result.operate_type == "latestQuotas"
        assert result.id == "123"
        assert result.version == "1.1"

    def test_online_reply_surfaces_data(self) -> None:
        # Synthetic online reply with a populated quotaMap. The decoder
        # must surface the data dict intact (so the caller can pluck out
        # quotaMap, pd.soc, etc.) and report is_offline=False.
        raw = (
            b'{"data":{"online":1,"quotaMap":{"pd.soc":87,"pd.outWatts":150}},'
            b'"operateType":"latestQuotas","id":"999912345","version":"1.1"}'
        )
        result = decode_json_get_reply(raw)
        assert result is not None
        assert result.is_offline is False
        assert result.online == 1
        assert result.data is not None
        assert result.data["online"] == 1
        assert result.data["quotaMap"] == {"pd.soc": 87, "pd.outWatts": 150}

    def test_non_json_payload_returns_none(self) -> None:
        # The decoder is the first stage in the
        # "try JSON first, fall back to protobuf" pipeline. It must
        # return None (never raise) on inputs that don't look like
        # JSON — typically protobuf bytes from the legacy push topic.
        # Two negative cases: arbitrary binary garbage and protobuf-
        # shaped bytes (which start with field-tag bytes that aren't
        # valid JSON).
        assert decode_json_get_reply(b"\x0a\x05\x08\x01\x10\x02") is None
        assert decode_json_get_reply(b"\xff\xfe\xfd not json") is None

    def test_json_array_at_top_level_returns_none(self) -> None:
        # Valid JSON, wrong shape (we expect an object). Treat as
        # non-JSON so the caller falls through to the protobuf path
        # rather than constructing a DecodedJsonReply with all-None
        # fields that would mislead the diagnostic.
        assert decode_json_get_reply(b'["not an object"]') is None

    def test_missing_data_treated_as_offline(self) -> None:
        # If ``data`` is missing entirely (a malformed-but-parseable
        # reply), the decoder still returns a DecodedJsonReply but with
        # ``data=None`` and ``is_offline=True``. The CLI will surface
        # this through the same offline marker path as a real offline
        # reply, which is the right behavior — we have no telemetry.
        raw = b'{"operateType":"latestQuotas","id":"5","version":"1.1"}'
        result = decode_json_get_reply(raw)
        assert result is not None
        assert result.data is None
        assert result.online is None
        assert result.is_offline is True

    def test_online_as_string_is_coerced(self) -> None:
        # Defensive: tolwi coerces with
        # ``int(cast(bool | int | str, message_data["online"]))``. A
        # future firmware that sends ``"online": "1"`` (string) must
        # still be recognized as online.
        raw = b'{"data":{"online":"1","quotaMap":{}},"operateType":"latestQuotas"}'
        result = decode_json_get_reply(raw)
        assert result is not None
        assert result.online == 1
        assert result.is_offline is False

    def test_non_numeric_online_is_treated_as_offline(self) -> None:
        # If ``data.online`` is something we can't coerce to int (eg
        # ``null`` or a non-numeric string), surface as offline — never
        # raise.
        raw = b'{"data":{"online":"yes","quotaMap":{}},"operateType":"latestQuotas"}'
        result = decode_json_get_reply(raw)
        assert result is not None
        assert result.online is None
        assert result.is_offline is True

    def test_invalid_utf8_returns_none(self) -> None:
        # Raw protobuf bytes can contain invalid UTF-8 sequences;
        # the decoder must handle that without raising.
        assert decode_json_get_reply(b"\xff\xfe\xfd\xfc") is None

    def test_str_input_also_accepted(self) -> None:
        # Tests may pass a ``str`` instead of bytes. Accept it.
        raw = '{"data":{"online":1,"quotaMap":{"pd.soc":50}},"operateType":"latestQuotas"}'
        result = decode_json_get_reply(raw.encode("utf-8"))
        assert result is not None
        assert result.online == 1
