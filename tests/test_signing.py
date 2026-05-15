"""Tests for the HMAC-SHA256 signing module.

The expected signatures here were computed by hand using Python's built-in
``hmac`` module against the documented EcoFlow signing scheme; see the
docstring at the top of ``signing.py`` for the algorithm. We pin every
input (access key, secret key, nonce, timestamp) so the test is
deterministic and any drift in our implementation will be caught.

The verified scheme (matches the tolwi/hassio-ecoflow-cloud production
reference): sort user params alphabetically, join with ``&``, then append
``&accessKey=<AK>&nonce=<N>&timestamp=<TS>`` in that fixed order. The auth
triple is NOT interleaved with user params alphabetically.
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
    def test_sorts_user_params_then_appends_auth_triple_in_fixed_order(self) -> None:
        # User params get sorted alphabetically (`aaa < sn < zzz`) and then
        # `accessKey`, `nonce`, `timestamp` are appended at the end in that
        # exact order — even though alphabetically `accessKey` would come
        # before `sn` and `zzz`. The user params and the auth triple are
        # NOT interleaved.
        params = {"zzz": "3", "aaa": "1", "sn": "SN"}
        out = build_signing_string(params, "AK", "N", 42)
        assert out == "aaa=1&sn=SN&zzz=3&accessKey=AK&nonce=N&timestamp=42"

    def test_empty_params_yields_auth_triple_only(self) -> None:
        # No user params -> the canonical string is just the auth triple.
        out = build_signing_string({}, "AK", "111", 999)
        assert out == "accessKey=AK&nonce=111&timestamp=999"

    def test_preserves_already_flattened_dotted_keys(self) -> None:
        # Dotted keys (from nested dicts) sort alphabetically among the
        # user params, then the auth triple is appended.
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
        # Hand-computed (and re-verified with hmac below). Canonical string:
        # sorted user params, then auth triple appended last in fixed order.
        signing_string = (
            "page=1&sn=DELTA3PLUS-ABC&accessKey=AK_TEST_123&nonce=345678&timestamp=1700000000000"
        )
        expected = "78d3d97310a5c65fea009f9a87a56ae64f492afec8bac9048d1c7a36c955eddb"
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
        # We deliberately do NOT send Content-Type on GET — the tolwi
        # reference implementation omits it, and it's not part of the
        # signature anyway.
        headers = build_signed_headers(
            access_key="AK_TEST_123",
            secret_key="SK_TEST_456",
            method="GET",
            path="/iot-open/sign/device/list",
            nonce="000001",
            timestamp_ms=1700000000000,
        )
        assert headers.keys() == {"accessKey", "nonce", "timestamp", "sign"}

    def test_signature_matches_hand_computed_for_empty_params(self) -> None:
        # No user params, so canonical string is just the auth triple.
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

    def test_signature_matches_hand_computed_for_query_body(self) -> None:
        # User params sort alphabetically (page < sn) and then the auth
        # triple appends last in fixed order.
        # Canonical:
        #   page=1&sn=DELTA3PLUS-ABC&accessKey=AK_TEST_123
        #   &nonce=345678&timestamp=1700000000000
        headers = build_signed_headers(
            access_key="AK_TEST_123",
            secret_key="SK_TEST_456",
            method="POST",
            path="/iot-open/sign/device/quota/all",
            body={"sn": "DELTA3PLUS-ABC", "page": 1},
            nonce="345678",
            timestamp_ms=1700000000000,
        )
        expected = "78d3d97310a5c65fea009f9a87a56ae64f492afec8bac9048d1c7a36c955eddb"
        assert headers["sign"] == expected

    def test_signature_matches_hand_computed_for_sn_only(self) -> None:
        # The real-API case that needs to work: GET /quota/all?sn=...
        # Canonical:
        #   sn=P351ZAH4PGCJ0425&accessKey=AK_X&nonce=N_X&timestamp=1700000000000
        # i.e. the user param comes first, then auth triple appended last.
        headers = build_signed_headers(
            access_key="AK_X",
            secret_key="SK_X",
            method="GET",
            path="/iot-open/sign/device/quota/all",
            query={"sn": "P351ZAH4PGCJ0425"},
            nonce="N_X",
            timestamp_ms=1700000000000,
        )
        expected = "89cd211da300debbde84fef6ee4c0e2f2515e70963880e3100becb0bf18a5645"
        assert headers["sign"] == expected
        # Re-prove the exact canonical bytes a developer would expect to see.
        assert (
            compute_signature(
                "sn=P351ZAH4PGCJ0425&accessKey=AK_X&nonce=N_X&timestamp=1700000000000",
                "SK_X",
            )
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
