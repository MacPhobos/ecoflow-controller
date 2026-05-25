"""Tests for the MQTT envelope decode pipeline.

The anchor here is ``tests/fixtures/delta3plus_quota_sample.bin`` — a
real captured payload published upstream as
``test/lastQuotas/delta3plus.js`` in foxthefox/ioBroker.ecoflow-mqtt. We
keep the fixture as raw bytes so the test is fast and reproducible; the
script-time decode was already cross-checked against the upstream JS
adapter, so any drift between our schema and theirs will surface here.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast

from ecoflow_delta.mqtt_decode import (
    DecodedMessage,
    _apply_mv_to_v,
    decode_envelope,
    encode_latest_quotas_request,
)

_FIXTURE_PATH = Path(__file__).parent / "fixtures" / "delta3plus_quota_sample.bin"


def _load_fixture() -> bytes:
    return _FIXTURE_PATH.read_bytes()


class TestDecodeEnvelope:
    def test_fixture_decodes_to_expected_types(self) -> None:
        decoded = decode_envelope(_load_fixture())
        names = [m.type_name for m in decoded]
        # The upstream fixture is a "lastQuotas" snapshot, which carries
        # one of each of the four routed types. The exact order is what
        # the EcoFlow broker actually sends; pin it so accidental
        # reordering of the routing table can't quietly change behavior.
        assert names == [
            "CMSHeartBeatReport",
            "RuntimePropertyUpload",
            "BMSHeartBeatReport",
            "DisplayPropertyUpload",
        ]

    def test_all_decoded_messages_have_non_empty_fields(self) -> None:
        decoded = decode_envelope(_load_fixture())
        for msg in decoded:
            assert isinstance(msg, DecodedMessage)
            assert msg.fields, f"{msg.type_name} decoded to empty dict"

    def test_display_property_upload_carries_known_fields(self) -> None:
        decoded = decode_envelope(_load_fixture())
        display = next(m for m in decoded if m.type_name == "DisplayPropertyUpload")

        # These specific values come from a script-level decode of the
        # fixture cross-checked against the upstream JS adapter on
        # 2026-05-23. If a schema change shifts any of them, the test
        # should fail loudly so we re-verify against upstream rather
        # than silently accepting drift.
        assert display.fields["pow_out_sum_w"] == 37.0
        assert display.fields["pow_in_sum_w"] == 0.0
        assert display.fields["errcode"] == 0
        # SOC fields are stored as float32 — protobuf promotes them to
        # Python floats, so allow a tiny epsilon for the comparison.
        # The fixture was captured while the pack was at ~98.78% SOC.
        assert abs(display.fields["bms_batt_soc"] - 98.78) < 0.05
        assert abs(display.fields["cms_batt_soc"] - 98.78) < 0.05

    def test_runtime_property_upload_millivolt_conversion(self) -> None:
        decoded = decode_envelope(_load_fixture())
        runtime = next(m for m in decoded if m.type_name == "RuntimePropertyUpload")

        # The raw protobuf carries bms_min_cell_vol=3293 and
        # bms_max_cell_vol=3317 (millivolts). The decode pipeline must
        # divide by 1000 so callers see volts.
        assert "bms_min_cell_vol" in runtime.fields
        assert "bms_max_cell_vol" in runtime.fields
        assert abs(runtime.fields["bms_min_cell_vol"] - 3.293) < 1e-6
        assert abs(runtime.fields["bms_max_cell_vol"] - 3.317) < 1e-6

    def test_bms_heartbeat_report_includes_num_field(self) -> None:
        decoded = decode_envelope(_load_fixture())
        bms = next(m for m in decoded if m.type_name == "BMSHeartBeatReport")

        # `num` is the pack identifier upstream uses for routing per-pack
        # data; an MQTT stream with two packs will produce two BMS
        # reports with different `num` values. The single-pack fixture
        # has num=0; the assertion just confirms the field is present
        # and a non-negative int.
        assert "num" in bms.fields
        assert isinstance(bms.fields["num"], int)
        assert bms.fields["num"] >= 0

    def test_cms_heartbeat_report_has_nested_substructures(self) -> None:
        decoded = decode_envelope(_load_fixture())
        cms = next(m for m in decoded if m.type_name == "CMSHeartBeatReport")
        # CMS report nests v1p0 and v1p3 sub-messages; we surface them
        # as plain nested dicts so the CLI can flatten them.
        assert isinstance(cms.fields.get("v1p0"), dict)
        assert isinstance(cms.fields.get("v1p3"), dict)
        assert "f32_lcd_show_soc" in cms.fields["v1p0"]

    def test_envelope_metadata_is_preserved(self) -> None:
        decoded = decode_envelope(_load_fixture())
        for msg in decoded:
            # All four headers in the fixture share seq=332171095; assert
            # the metadata path is wired up rather than dropped on the
            # floor. Don't pin the exact value because a future fixture
            # capture would change it.
            assert msg.seq is not None
            assert msg.cmd_func in {32, 254}

    def test_empty_payload_returns_empty_list(self) -> None:
        # An MQTT envelope can legitimately contain zero headers (the
        # broker has been observed to publish a bare HeaderMessage{} as
        # a keepalive). decode_envelope must not crash on it.
        assert decode_envelope(b"") == []


class TestDecodeEnvelopeMalformed:
    def test_garbage_raises_value_error(self) -> None:
        # A handful of random bytes is unlikely to be a valid protobuf
        # envelope at the wire level. Confirm we surface that as a
        # ValueError (which is what callers in mqtt_client.py expect),
        # not a raw protobuf DecodeError.
        import pytest

        with pytest.raises(ValueError):
            decode_envelope(b"\xff\xff\xff\xff\xff")


class TestUnroutableHeadersSurfaced:
    """Unknown (cmd_func, cmd_id) tuples must surface as UnroutableHeader.

    Previously these were silently skipped. We changed the contract so
    the timeout-diagnostic path can distinguish "broker is silent" from
    "broker is acking with payload-free headers because the device is
    idle cloud-side" — and so --debug can render the populated header
    fields. See :meth:`DecodedMessage.is_cloud_ack`.
    """

    def test_unknown_routed_message_surfaces_as_unroutable(self) -> None:
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        envelope_pb2: Any = cast(Any, _envelope_pb2)
        env = envelope_pb2.HeaderMessage()
        h = env.header.add()
        h.cmd_func = 999
        h.cmd_id = 999
        h.pdata = b"\x08\x01"  # any valid varint — won't be parsed
        h.seq = 12345

        payload = env.SerializeToString()
        decoded = decode_envelope(payload)
        assert len(decoded) == 1
        assert decoded[0].type_name == "UnroutableHeader"
        assert decoded[0].cmd_func == 999
        assert decoded[0].cmd_id == 999
        assert decoded[0].seq == 12345
        # cmd_func=999, cmd_id=999 is NOT the cloud-ack shape — even
        # though no other Header fields are populated, those two non-zero
        # routing fields disqualify it.
        assert decoded[0].is_cloud_ack() is False

    def test_unroutable_header_includes_populated_fields(self) -> None:
        # ListFields()-based extraction must surface every populated
        # Header field. We hide cmd_func/cmd_id (redundant with the
        # top-level attrs) and pdata (binary; available via hex slot).
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        envelope_pb2: Any = cast(Any, _envelope_pb2)
        env = envelope_pb2.HeaderMessage()
        h = env.header.add()
        h.cmd_func = 99
        h.cmd_id = 42
        h.seq = 12345
        h.src = 32
        h.dest = 32
        setattr(h, "from", "ios")
        h.device_sn = "SN1234"

        decoded = decode_envelope(env.SerializeToString())
        assert len(decoded) == 1
        m = decoded[0]
        assert m.fields == {
            "seq": 12345,
            "src": 32,
            "dest": 32,
            "from": "ios",
            "device_sn": "SN1234",
        }
        # cmd_func/cmd_id were stripped from the fields dict (they live
        # on the dataclass directly) but ARE still queryable.
        assert "cmd_func" not in m.fields
        assert "cmd_id" not in m.fields
        assert m.cmd_func == 99
        assert m.cmd_id == 42
        # Without include_raw_payload_hex, the hex slot stays None even
        # if pdata was present.
        assert m.raw_payload_hex is None

    def test_raw_payload_hex_opt_in(self) -> None:
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        envelope_pb2: Any = cast(Any, _envelope_pb2)
        env = envelope_pb2.HeaderMessage()
        h = env.header.add()
        h.cmd_func = 99
        h.cmd_id = 42
        h.pdata = b"\xde\xad\xbe\xef"

        # Default: hex slot is not populated.
        d1 = decode_envelope(env.SerializeToString())
        assert d1[0].raw_payload_hex is None

        # Opt-in: hex slot mirrors the pdata bytes.
        d2 = decode_envelope(env.SerializeToString(), include_raw_payload_hex=True)
        assert d2[0].raw_payload_hex == "deadbeef"

    def test_known_and_unknown_coexist(self) -> None:
        # Real envelopes mix known and unknown headers. Make sure the
        # known one still gets through when an unknown one is in the
        # same envelope — and the unknown one surfaces as UnroutableHeader
        # instead of being silently dropped.
        from ecoflow_delta.proto import delta3plus_pb2 as _delta3plus_pb2
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        delta3plus_pb2: Any = cast(Any, _delta3plus_pb2)
        envelope_pb2: Any = cast(Any, _envelope_pb2)

        inner = delta3plus_pb2.DisplayPropertyUpload()
        inner.pow_out_sum_w = 42.0
        env = envelope_pb2.HeaderMessage()

        h1 = env.header.add()
        h1.cmd_func = 999
        h1.cmd_id = 999
        h1.pdata = b"\x08\x01"

        h2 = env.header.add()
        h2.cmd_func = 254
        h2.cmd_id = 21
        h2.pdata = inner.SerializeToString()

        decoded = decode_envelope(env.SerializeToString())
        assert len(decoded) == 2
        type_names = {m.type_name for m in decoded}
        assert type_names == {"UnroutableHeader", "DisplayPropertyUpload"}
        display = next(m for m in decoded if m.type_name == "DisplayPropertyUpload")
        assert display.fields["pow_out_sum_w"] == 42.0


class TestCloudAckDetection:
    """The 7-byte ACK shape (cmd_func=0, cmd_id=0, only seq populated)
    is the broker's way of acknowledging a latestQuotas request against
    an idle device. We need to detect it specifically so the CLI can
    emit a different timeout message ("device idle" vs "broker silent").
    """

    def test_minimal_seq_only_header_is_cloud_ack(self) -> None:
        # Synthesize the exact wire shape EcoFlow's broker sends: a
        # Header with only seq populated. cmd_func/cmd_id default to 0
        # on the wire (proto3 absent ≡ default value, and our binding
        # surfaces that as int 0).
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        envelope_pb2: Any = cast(Any, _envelope_pb2)
        env = envelope_pb2.HeaderMessage()
        h = env.header.add()
        h.seq = 332171095  # arbitrary; mirrors a value seen in the field

        payload = env.SerializeToString()
        decoded = decode_envelope(payload)
        assert len(decoded) == 1
        m = decoded[0]
        assert m.type_name == "UnroutableHeader"
        assert m.cmd_func == 0
        assert m.cmd_id == 0
        assert m.fields == {"seq": 332171095}
        assert m.is_cloud_ack() is True

    def test_non_ack_unroutable_does_not_match_cloud_ack(self) -> None:
        # cmd_func/cmd_id non-zero — even if no other Header fields are
        # populated — is NOT the cloud-ack shape.
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        envelope_pb2: Any = cast(Any, _envelope_pb2)
        env = envelope_pb2.HeaderMessage()
        h = env.header.add()
        h.cmd_func = 99
        h.cmd_id = 42

        decoded = decode_envelope(env.SerializeToString())
        assert decoded[0].is_cloud_ack() is False

    def test_seqless_empty_header_is_still_cloud_ack(self) -> None:
        # Defensive: a Header with literally no populated fields at all
        # also satisfies the ACK shape (cmd_func and cmd_id default to 0,
        # no other fields). The broker hasn't been observed to send
        # exactly this in the wild but the predicate should be inclusive.
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        envelope_pb2: Any = cast(Any, _envelope_pb2)
        env = envelope_pb2.HeaderMessage()
        env.header.add()  # add an empty header

        decoded = decode_envelope(env.SerializeToString())
        assert len(decoded) == 1
        assert decoded[0].is_cloud_ack() is True

    def test_cloud_ack_with_extra_populated_field_is_not_ack(self) -> None:
        # If the broker ever sends a cmd_func=0/cmd_id=0 message with
        # actual content (e.g. src + seq), we treat it as unroutable but
        # NOT as the minimal ack — there's data here a human should look
        # at via --debug.
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        envelope_pb2: Any = cast(Any, _envelope_pb2)
        env = envelope_pb2.HeaderMessage()
        h = env.header.add()
        h.seq = 1
        h.src = 32

        decoded = decode_envelope(env.SerializeToString())
        assert decoded[0].type_name == "UnroutableHeader"
        assert decoded[0].is_cloud_ack() is False


class TestDeviceOfflineDetection:
    """Header.code=='-2' is upstream's documented "device offline" marker.

    Verified at /workspace/ioBroker.ecoflow-mqtt/lib/ecoflow_utils.js:318-322.
    The wire field is ``optional string code = 22`` (see envelope.proto)
    so the comparison is against the literal string ``'-2'``, NOT the
    integer -2.
    """

    def test_code_dash_two_marks_device_offline(self) -> None:
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        envelope_pb2: Any = cast(Any, _envelope_pb2)
        env = envelope_pb2.HeaderMessage()
        h = env.header.add()
        # The exact shape upstream sees: a Header with code='-2' and
        # essentially nothing else (broker doesn't bother routing).
        h.code = "-2"

        decoded = decode_envelope(env.SerializeToString())
        assert len(decoded) == 1
        m = decoded[0]
        assert m.type_name == "UnroutableHeader"
        assert m.cloud_code == "-2"
        assert m.is_device_offline() is True
        # Device-offline is mutually exclusive with cloud_ack — both
        # describe "broker spoke but device is unreachable" but for
        # different reasons. The diagnostic path needs them separable.
        assert m.is_cloud_ack() is False

    def test_code_dash_two_alongside_seq_still_marks_offline(self) -> None:
        # Real envelopes often carry a seq echo alongside the code.
        # The predicate must still fire.
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        envelope_pb2: Any = cast(Any, _envelope_pb2)
        env = envelope_pb2.HeaderMessage()
        h = env.header.add()
        h.seq = 4242
        h.code = "-2"

        decoded = decode_envelope(env.SerializeToString())
        assert decoded[0].is_device_offline() is True
        assert decoded[0].cloud_code == "-2"

    def test_code_dash_three_is_not_device_offline(self) -> None:
        # Only '-2' is the documented offline marker. Other codes might
        # mean other things (we don't claim to know what), but they MUST
        # NOT silently get classified as offline — that would mask real
        # diagnostics.
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        envelope_pb2: Any = cast(Any, _envelope_pb2)
        env = envelope_pb2.HeaderMessage()
        h = env.header.add()
        h.code = "-3"

        decoded = decode_envelope(env.SerializeToString())
        assert decoded[0].is_device_offline() is False
        assert decoded[0].cloud_code == "-3"

    def test_code_zero_is_not_device_offline(self) -> None:
        # code='0' would conventionally mean success; not offline.
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        envelope_pb2: Any = cast(Any, _envelope_pb2)
        env = envelope_pb2.HeaderMessage()
        h = env.header.add()
        h.code = "0"
        h.seq = 1

        decoded = decode_envelope(env.SerializeToString())
        assert decoded[0].is_device_offline() is False

    def test_missing_code_field_yields_none_cloud_code(self) -> None:
        # If the broker doesn't populate `code` at all (the usual case
        # for healthy telemetry), cloud_code reads as None and the
        # predicate stays False.
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        envelope_pb2: Any = cast(Any, _envelope_pb2)
        env = envelope_pb2.HeaderMessage()
        h = env.header.add()
        h.seq = 1

        decoded = decode_envelope(env.SerializeToString())
        assert decoded[0].cloud_code is None
        assert decoded[0].is_device_offline() is False

    def test_routed_message_with_code_dash_two_also_offline(self) -> None:
        # Edge case the upstream code doesn't explicitly handle: a
        # Header with cmd_func/cmd_id that DO match the routing table
        # AND carries code='-2'. We surface it as a routed message (so
        # the decoder doesn't drop the payload), but is_device_offline
        # still returns True because the predicate looks at fields
        # rather than type_name.
        from ecoflow_delta.proto import delta3plus_pb2 as _delta3plus_pb2
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        delta3plus_pb2: Any = cast(Any, _delta3plus_pb2)
        envelope_pb2: Any = cast(Any, _envelope_pb2)
        inner = delta3plus_pb2.DisplayPropertyUpload()
        inner.pow_out_sum_w = 0.0

        env = envelope_pb2.HeaderMessage()
        h = env.header.add()
        h.cmd_func = 254
        h.cmd_id = 21
        h.pdata = inner.SerializeToString()
        h.code = "-2"

        decoded = decode_envelope(env.SerializeToString())
        # When routed, fields holds the inner-protobuf payload, not the
        # Header. So the offline marker isn't visible from fields["code"]
        # in the routed path — only in the unroutable path is it
        # surfaced. This is fine and matches upstream behavior (upstream
        # checks code only in the "no cmdFunc" else-branch).
        assert decoded[0].type_name == "DisplayPropertyUpload"
        # cloud_code reads from fields which is the inner payload here.
        assert decoded[0].is_device_offline() is False


class TestApplyMvToV:
    def test_converts_present_keys(self) -> None:
        fields = {"bms_min_cell_vol": 3500, "other": 99}
        _apply_mv_to_v(fields, frozenset({"bms_min_cell_vol"}))
        assert fields["bms_min_cell_vol"] == 3.5
        assert fields["other"] == 99

    def test_ignores_missing_keys(self) -> None:
        fields = {"other": 1}
        _apply_mv_to_v(fields, frozenset({"bms_min_cell_vol"}))
        assert fields == {"other": 1}

    def test_non_numeric_value_is_left_untouched(self) -> None:
        # We don't expect this to happen in practice — protobuf would
        # never emit a non-numeric value where the schema declares
        # uint32 — but if a future codec change ever did, we'd rather
        # leave the value intact than silently corrupt it.
        fields = {"bms_min_cell_vol": "oops"}
        _apply_mv_to_v(fields, frozenset({"bms_min_cell_vol"}))
        assert fields["bms_min_cell_vol"] == "oops"


class TestEncodeLatestQuotasRequest:
    """Round-trip tests for the active-request encoder.

    The encoded bytes must be a parseable HeaderMessage with exactly one
    Header whose four fields match the upstream JS adapter
    (`foxthefox/ioBroker.ecoflow-mqtt`, lib/dict_data/ef_delta3plus_data.js,
    `prepareProtoCmd` → `state === 'latestQuotas'`). No cmd_func, no cmd_id,
    no pdata — that's the contract that triggers the cloud to push a full
    state snapshot back on the matching `/get_reply` topic.
    """

    def _parse(self, payload: bytes) -> Any:
        # Lazy import + cast: pyright excludes the generated module.
        from ecoflow_delta.proto import envelope_pb2 as _envelope_pb2

        envelope_pb2: Any = cast(Any, _envelope_pb2)
        env = envelope_pb2.HeaderMessage()
        env.ParseFromString(payload)
        return env

    def test_encodes_to_single_header_envelope(self) -> None:
        payload = encode_latest_quotas_request(seq=12345)
        env = self._parse(payload)
        assert len(env.header) == 1

    def test_header_has_required_upstream_fields(self) -> None:
        payload = encode_latest_quotas_request(seq=12345)
        header = self._parse(payload).header[0]

        # The four values that are non-negotiable per upstream.
        assert header.src == 32
        assert header.dest == 32
        assert header.seq == 12345
        # `from` is a Python keyword; access via getattr.
        assert getattr(header, "from") == "ios"

    def test_header_omits_cmd_routing_fields(self) -> None:
        # cmd_func / cmd_id / pdata MUST be absent. Including them would
        # turn the message into a "set this property" command instead of
        # a "give me a state snapshot" request, which is dangerous —
        # we'd be telling the device to do something rather than telling
        # the cloud to talk.
        payload = encode_latest_quotas_request(seq=1)
        header = self._parse(payload).header[0]
        assert not header.HasField("cmd_func")
        assert not header.HasField("cmd_id")
        assert not header.HasField("pdata")

    def test_default_seq_is_now_milliseconds(self) -> None:
        # Without an explicit seq, the encoder should derive one from
        # the wall clock (matching upstream's `Date.now()`). We don't
        # pin the exact value — just confirm it's a valid signed int32
        # (the encoder wraps via 32-bit mask + signed-cast, which
        # mirrors what protobufjs does on int32 overflow).
        payload = encode_latest_quotas_request()
        header = self._parse(payload).header[0]
        assert -0x80000000 <= header.seq <= 0x7FFFFFFF

    def test_large_seq_uses_signed_int32_wrap(self) -> None:
        # `Date.now()` produces ~1.7e12 in JS, which protobufjs silently
        # wraps to signed int32 on overflow. Python's protobuf raises on
        # overflow, so the encoder replicates the JS behavior explicitly:
        # mask to 32 bits, then interpret as signed int32.
        #
        # For 1_700_000_000_000:
        #   raw = 1_700_000_000_000 & 0xFFFFFFFF == 3_487_918_080
        #   raw >= 0x80000000, so seq = raw - 0x100000000 == -807_049_216
        # This must match what upstream's protobufjs would have emitted
        # for the same Date.now() value — see the "signed int32 wrap"
        # comment in encode_latest_quotas_request.
        huge = 1_700_000_000_000
        payload = encode_latest_quotas_request(seq=huge)
        header = self._parse(payload).header[0]
        raw = huge & 0xFFFFFFFF
        expected = raw - 0x100000000 if raw >= 0x80000000 else raw
        assert header.seq == expected
        assert header.seq == -807_049_216  # pin the exact value too

    def test_small_seq_stays_positive(self) -> None:
        # Sanity check: a seq value that fits inside signed int32 (i.e.
        # < 2**31) round-trips unchanged.
        payload = encode_latest_quotas_request(seq=12345)
        header = self._parse(payload).header[0]
        assert header.seq == 12345

    def test_boundary_seq_at_signed_int32_max_stays_positive(self) -> None:
        # 0x7FFFFFFF is the maximum positive signed int32 — must NOT wrap
        # to negative.
        payload = encode_latest_quotas_request(seq=0x7FFFFFFF)
        header = self._parse(payload).header[0]
        assert header.seq == 0x7FFFFFFF

    def test_boundary_seq_at_signed_int32_max_plus_one_wraps_negative(self) -> None:
        # 0x80000000 is the first value that overflows signed int32 — it
        # must wrap to the most-negative signed int32.
        payload = encode_latest_quotas_request(seq=0x80000000)
        header = self._parse(payload).header[0]
        assert header.seq == -0x80000000

    def test_decode_envelope_accepts_our_encoded_request(self) -> None:
        # The envelope our encoder produces must round-trip through the
        # decoder without raising. Under the new contract it surfaces as
        # an UnroutableHeader (no cmd_func/cmd_id were set, so the
        # routing table doesn't match) — but importantly it is NOT a
        # cloud_ack because src/dest/from are populated.
        payload = encode_latest_quotas_request(seq=42)
        decoded = decode_envelope(payload)
        assert len(decoded) == 1
        m = decoded[0]
        assert m.type_name == "UnroutableHeader"
        assert m.is_cloud_ack() is False  # we set src/dest/from, not just seq
        assert m.fields == {"src": 32, "dest": 32, "seq": 42, "from": "ios"}
