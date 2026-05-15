"""Tests for the HMAC-SHA256 signing module.

The expected signatures here were computed by hand using Python's built-in
``hmac`` module against the documented EcoFlow signing scheme; see the
docstring at the top of ``signing.py`` for the algorithm. We pin every
input (access key, secret key, nonce, timestamp) so the test is
deterministic and any drift in our implementation will be caught.
"""

from __future__ import annotations

import hashlib
import hmac

import pytest

from ecoflow_delta.signing import (
    build_signed_headers,
    build_signing_string,
    compute_signature,
    flatten_params,
)

# ---------------------------------------------------------------------------
# flatten_params
# ---------------------------------------------------------------------------


class TestFlattenParams:
    def test_returns_empty_dict_for_none(self) -> None:
        assert flatten_params(None) == {}

    def test_returns_empty_dict_for_empty_mapping(self) -> None:
        assert flatten_params({}) == {}

    def test_flattens_scalar_top_level(self) -> None:
        assert flatten_params({"a": 1, "b": "two"}) == {"a": "1", "b": "two"}

    def test_flattens_nested_dict_with_dot_notation(self) -> None:
        result = flatten_params({"a": {"b": {"c": 1}}})
        assert result == {"a.b.c": "1"}

    def test_flattens_list_with_bracket_index(self) -> None:
        result = flatten_params({"items": [10, 20, 30]})
        assert result == {"items[0]": "10", "items[1]": "20", "items[2]": "30"}

    def test_flattens_list_of_dicts(self) -> None:
        result = flatten_params({"items": [{"name": "a"}, {"name": "b"}]})
        assert result == {"items[0].name": "a", "items[1].name": "b"}

    def test_converts_none_to_empty_string(self) -> None:
        # The EcoFlow docs are vague on None handling; we render None as
        # the empty string so the key still appears in the signing payload.
        assert flatten_params({"a": None}) == {"a": ""}

    def test_renders_booleans_as_lowercase_text(self) -> None:
        # Matches JSON's textual representation, which is what most
        # signing schemes assume.
        assert flatten_params({"on": True, "off": False}) == {"on": "true", "off": "false"}


# ---------------------------------------------------------------------------
# build_signing_string
# ---------------------------------------------------------------------------


class TestBuildSigningString:
    def test_sorts_user_params_and_auth_keys_together_alphabetically(self) -> None:
        # User params with keys both before and after the auth triple to
        # prove genuine interleaving: alphabetical order is
        # `aaa < accessKey < nonce < sn < timestamp < zzz`.
        params = {"zzz": "3", "aaa": "1", "sn": "SN"}
        out = build_signing_string(params, "AK", "N", 42)
        assert out == "aaa=1&accessKey=AK&nonce=N&sn=SN&timestamp=42&zzz=3"

    def test_empty_params_yields_auth_triple_in_alphabetical_order(self) -> None:
        # accessKey < nonce < timestamp by ASCII, so this is also the order
        # an older "append at the end" implementation produced. This test
        # is intentionally identical to the old one so we know the empty
        # case still works (which is why list_devices kept succeeding even
        # while quota/all was broken).
        out = build_signing_string({}, "AK", "111", 999)
        assert out == "accessKey=AK&nonce=111&timestamp=999"

    def test_preserves_already_flattened_dotted_keys(self) -> None:
        # Dotted keys (from nested dicts) still sort alphabetically with
        # the auth triple. `a.b` and `a.c` come before `accessKey`
        # alphabetically because '.' (0x2E) sorts before any letter.
        params = {"a.b": "1", "a.c": "2"}
        out = build_signing_string(params, "AK", "n", 1)
        assert out == "a.b=1&a.c=2&accessKey=AK&nonce=n&timestamp=1"

    def test_rejects_user_param_named_access_key(self) -> None:
        with pytest.raises(ValueError, match="accessKey"):
            build_signing_string({"accessKey": "user-value"}, "AK", "N", 1)

    def test_rejects_user_param_named_nonce(self) -> None:
        with pytest.raises(ValueError, match="nonce"):
            build_signing_string({"nonce": "user-value"}, "AK", "N", 1)

    def test_rejects_user_param_named_timestamp(self) -> None:
        with pytest.raises(ValueError, match="timestamp"):
            build_signing_string({"timestamp": "user-value"}, "AK", "N", 1)


# ---------------------------------------------------------------------------
# compute_signature — deterministic, hand-computed expected output
# ---------------------------------------------------------------------------


class TestComputeSignature:
    def test_known_input_produces_known_hex_digest(self) -> None:
        # Hand-computed (and re-verified with hmac below). Canonical string
        # has all keys (user params + auth triple) sorted alphabetically.
        signing_string = (
            "accessKey=AK_TEST_123&nonce=345678&page=1&sn=DELTA3PLUS-ABC&timestamp=1700000000000"
        )
        expected = "d9d36312a5626c08055802b275508ee00612595b9099e0cc90c63a54e9b7ec10"
        assert compute_signature(signing_string, "SK_TEST_456") == expected

    def test_matches_python_stdlib_hmac(self) -> None:
        # Belt and suspenders: confirm our function is equivalent to the
        # stdlib it wraps. If anyone ever swaps the algorithm out (e.g. a
        # vendor library), this test will catch it.
        signing_string = "x=1&accessKey=K&nonce=N&timestamp=T"
        secret = "s3cret"
        expected = hmac.new(secret.encode(), signing_string.encode(), hashlib.sha256).hexdigest()
        assert compute_signature(signing_string, secret) == expected

    def test_output_is_lowercase_hex(self) -> None:
        sig = compute_signature("a=1&accessKey=K&nonce=N&timestamp=T", "s")
        assert sig == sig.lower()
        assert all(c in "0123456789abcdef" for c in sig)


# ---------------------------------------------------------------------------
# build_signed_headers
# ---------------------------------------------------------------------------


class TestBuildSignedHeaders:
    def test_returns_required_header_set(self) -> None:
        headers = build_signed_headers(
            access_key="AK_TEST_123",
            secret_key="SK_TEST_456",
            method="GET",
            path="/iot-open/sign/device/list",
            nonce="000001",
            timestamp_ms=1700000000000,
        )
        # Every header the EcoFlow API examines must be present.
        assert headers.keys() == {
            "accessKey",
            "nonce",
            "timestamp",
            "sign",
            "Content-Type",
        }

    def test_signature_matches_hand_computed_for_empty_params(self) -> None:
        headers = build_signed_headers(
            access_key="AK_TEST_123",
            secret_key="SK_TEST_456",
            method="GET",
            path="/iot-open/sign/device/list",
            nonce="000001",
            timestamp_ms=1700000000000,
        )
        expected = "bba4f569dd7a5e5787e16c7839a2fea51c5bfd9933c79d3c6c46b885fcfee655"
        assert headers["sign"] == expected
        assert headers["accessKey"] == "AK_TEST_123"
        assert headers["nonce"] == "000001"
        assert headers["timestamp"] == "1700000000000"
        assert headers["Content-Type"] == "application/json"

    def test_signature_matches_hand_computed_for_query_body(self) -> None:
        # Body has multiple keys to confirm the canonical string interleaves
        # user params with the auth triple alphabetically. Hand-computed
        # canonical string:
        #   accessKey=AK_TEST_123&nonce=345678&page=1
        #   &sn=DELTA3PLUS-ABC&timestamp=1700000000000
        headers = build_signed_headers(
            access_key="AK_TEST_123",
            secret_key="SK_TEST_456",
            method="POST",
            path="/iot-open/sign/device/quota/all",
            body={"sn": "DELTA3PLUS-ABC", "page": 1},
            nonce="345678",
            timestamp_ms=1700000000000,
        )
        expected = "d9d36312a5626c08055802b275508ee00612595b9099e0cc90c63a54e9b7ec10"
        assert headers["sign"] == expected

    def test_signature_matches_hand_computed_for_sn_only(self) -> None:
        # The case that broke against the real EcoFlow API. `sn` sorts
        # between `nonce` and `timestamp` alphabetically, so the old
        # "append auth triple at the end" implementation produced a
        # different canonical string than the server expected. This test
        # pins the correct behavior:
        #   canonical = "accessKey=AK&nonce=N&sn=SN&timestamp=1700000000000"
        # i.e. user params interleave with the auth triple alphabetically.
        headers = build_signed_headers(
            access_key="AK",
            secret_key="SK",
            method="GET",
            path="/iot-open/sign/device/quota/all",
            query={"sn": "SN"},
            nonce="N",
            timestamp_ms=1700000000000,
        )
        expected = "180eed0196f0830332e38aff82b6ccc04ad789447e21c8e40e4bdf6daa25d364"
        assert headers["sign"] == expected
        # Re-prove the canonical string by computing the signature directly
        # against the exact bytes a developer would expect to see.
        assert (
            compute_signature("accessKey=AK&nonce=N&sn=SN&timestamp=1700000000000", "SK")
            == expected
        )

    def test_query_and_body_are_merged_with_body_winning(self) -> None:
        # Defensive choice; documented in signing.py's docstring.
        h1 = build_signed_headers(
            access_key="AK",
            secret_key="SK",
            method="POST",
            path="/x",
            query={"page": 1, "sn": "OLD"},
            body={"sn": "NEW"},
            nonce="N",
            timestamp_ms=1,
        )
        h2 = build_signed_headers(
            access_key="AK",
            secret_key="SK",
            method="POST",
            path="/x",
            body={"page": 1, "sn": "NEW"},
            nonce="N",
            timestamp_ms=1,
        )
        assert h1["sign"] == h2["sign"]

    def test_default_nonce_and_timestamp_are_filled_in(self) -> None:
        # We don't pin them here, but we can at least confirm they
        # populate to sensible types so downstream HTTP code doesn't choke.
        headers = build_signed_headers(
            access_key="AK",
            secret_key="SK",
            method="GET",
            path="/x",
        )
        assert headers["nonce"].isdigit()
        assert headers["timestamp"].isdigit()
        # Timestamp in ms should be at least 13 digits in current era.
        assert len(headers["timestamp"]) >= 13


# ---------------------------------------------------------------------------
# Placeholder for verification against an official example.
# ---------------------------------------------------------------------------


@pytest.mark.skip(
    reason="Pending verification against an official EcoFlow IoT API signing example."
)
def test_matches_official_example() -> None:  # pragma: no cover
    """When EcoFlow publishes a worked example with access key, secret,
    nonce, timestamp, request body and expected signature, drop those
    values in here and remove the skip marker. Until then, the other
    tests pin internal correctness but cannot prove byte-for-byte
    compatibility with the production server."""
    raise AssertionError("not implemented")
