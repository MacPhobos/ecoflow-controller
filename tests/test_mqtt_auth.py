"""Tests for the consumer-app MQTT credential negotiation.

The HTTP layer is mocked end-to-end via httpx's ``MockTransport`` so we
verify the request shape (URLs, headers, body, base64 encoding) without
ever opening a real socket. Doing it this way means a future EcoFlow
endpoint change shows up immediately as a unit-test failure instead of
during a 3am production incident.
"""

from __future__ import annotations

import base64
import json
from typing import Any

import httpx
import pytest

from ecoflow_delta.errors import EcoFlowAPIError, EcoFlowAuthError
from ecoflow_delta.mqtt_auth import (
    MqttCredentials,
    build_client_id,
    get_mqtt_credentials,
)

# ---------------------------------------------------------------------------
# Mock-server scaffolding
# ---------------------------------------------------------------------------


class _RecordingHandler:
    """Capture every request and reply with whatever script we feed it.

    Each call advances through ``responses`` in order. If we run out we
    return a 500 so accidental extra requests surface as a real test
    failure rather than a confusing replay loop.
    """

    def __init__(self, responses: list[httpx.Response]) -> None:
        self._responses = list(responses)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if not self._responses:
            return httpx.Response(500, json={"code": "1", "message": "unexpected extra call"})
        return self._responses.pop(0)


def _json_response(payload: dict[str, Any], status: int = 200) -> httpx.Response:
    return httpx.Response(
        status, content=json.dumps(payload), headers={"content-type": "application/json"}
    )


def _success_login_response() -> httpx.Response:
    return _json_response(
        {
            "code": "0",
            "message": "success",
            "data": {
                "token": "T0KEN-12345",
                "user": {"userId": 7890},
            },
        }
    )


def _success_cert_response(**overrides: Any) -> httpx.Response:
    data: dict[str, Any] = {
        "certificateAccount": "USERNAME_FROM_CERT",
        "certificatePassword": "PASSWORD_FROM_CERT",
        "url": "mqtt-e.ecoflow.com",
        "port": 8883,
        "protocol": "mqtts",
    }
    data.update(overrides)
    return _json_response({"code": "0", "message": "success", "data": data})


# ---------------------------------------------------------------------------
# Happy path
# ---------------------------------------------------------------------------


class TestGetMqttCredentials:
    @pytest.mark.anyio
    async def test_returns_credentials_dataclass(self) -> None:
        handler = _RecordingHandler([_success_login_response(), _success_cert_response()])
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            creds = await get_mqtt_credentials(
                "user@example.com",
                "hunter2",
                http_client=client,
            )

        assert isinstance(creds, MqttCredentials)
        assert creds.host == "mqtt-e.ecoflow.com"
        assert creds.port == 8883
        assert creds.protocol == "mqtts"
        assert creds.username == "USERNAME_FROM_CERT"
        assert creds.password == "PASSWORD_FROM_CERT"
        # user_id is normalized to str even though the API sends an int.
        assert creds.user_id == "7890"

    @pytest.mark.anyio
    async def test_login_request_uses_base64_password_and_mobile_headers(self) -> None:
        handler = _RecordingHandler([_success_login_response(), _success_cert_response()])
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            await get_mqtt_credentials("user@example.com", "hunter2", http_client=client)

        login_req = handler.requests[0]
        # URL
        assert str(login_req.url) == "https://api.ecoflow.com/auth/login"
        assert login_req.method == "POST"

        # Headers — the backend rejects requests with no mobile-app metadata.
        # We don't pin every header, but the critical ones must be present.
        # httpx lowercases header names internally.
        assert login_req.headers["content-type"] == "application/json"
        assert login_req.headers["platform"] == "android"
        assert "version" in login_req.headers
        assert "phonemodel" in login_req.headers
        # Upstream sets the User-Agent to okhttp/3.14.9 explicitly so we
        # don't show up to EcoFlow's edge as ``python-httpx/<ver>``. Pin
        # the value so a future refactor that drops the header gets
        # caught here (the field is the most likely lever EcoFlow uses
        # for "is this the real app").
        assert login_req.headers["user-agent"] == "okhttp/3.14.9"

        # Body — password must be base64(utf8(plaintext)), NOT hashed.
        body = json.loads(login_req.content)
        assert body["email"] == "user@example.com"
        assert body["scene"] == "IOT_APP"
        assert body["userType"] == "ECOFLOW"
        assert body["os"] == "android"
        expected_b64 = base64.b64encode(b"hunter2").decode("ascii")
        assert body["password"] == expected_b64

    @pytest.mark.anyio
    async def test_certification_request_carries_bearer_token(self) -> None:
        handler = _RecordingHandler([_success_login_response(), _success_cert_response()])
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            await get_mqtt_credentials("user@example.com", "hunter2", http_client=client)

        cert_req = handler.requests[1]
        assert cert_req.method == "GET"
        assert str(cert_req.url).startswith("https://api.ecoflow.com/iot-auth/app/certification")
        # The userId query param uses the value returned by /auth/login.
        assert "userId=7890" in str(cert_req.url)
        assert cert_req.headers["authorization"] == "Bearer T0KEN-12345"

    @pytest.mark.anyio
    async def test_missing_url_in_cert_response_falls_back_to_default(self) -> None:
        # When the EcoFlow certificate endpoint omits the broker URL/port
        # we use mqtt-e.ecoflow.com:8883 (matching the upstream JS
        # adapter). The auth flow itself should still succeed.
        cert = _success_cert_response()
        # Mutate to strip url/port/protocol.
        payload = json.loads(cert.content)
        for k in ("url", "port", "protocol"):
            payload["data"].pop(k, None)
        cert_stripped = _json_response(payload)

        handler = _RecordingHandler([_success_login_response(), cert_stripped])
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            creds = await get_mqtt_credentials("u@x.com", "pw", http_client=client)

        assert creds.host == "mqtt-e.ecoflow.com"
        assert creds.port == 8883
        assert creds.protocol == "mqtts"


# ---------------------------------------------------------------------------
# Sad path
# ---------------------------------------------------------------------------


class TestGetMqttCredentialsErrors:
    @pytest.mark.anyio
    async def test_401_on_login_raises_auth_error(self) -> None:
        handler = _RecordingHandler(
            [_json_response({"code": "401", "message": "bad creds"}, status=401)]
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(EcoFlowAuthError):
                await get_mqtt_credentials("u@x.com", "pw", http_client=client)

    @pytest.mark.anyio
    async def test_non_zero_code_on_login_raises_api_error(self) -> None:
        handler = _RecordingHandler([_json_response({"code": "1001", "message": "user banned"})])
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(EcoFlowAPIError):
                await get_mqtt_credentials("u@x.com", "pw", http_client=client)

    @pytest.mark.anyio
    async def test_missing_token_treated_as_auth_error(self) -> None:
        # API returned 200 + code 0 but no actual token — almost
        # certainly a credential issue at the application layer.
        handler = _RecordingHandler(
            [_json_response({"code": "0", "data": {"user": {"userId": 1}}})]
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(EcoFlowAuthError):
                await get_mqtt_credentials("u@x.com", "pw", http_client=client)

    @pytest.mark.anyio
    async def test_missing_certificate_account_raises_api_error(self) -> None:
        bad_cert = _json_response({"code": "0", "data": {"certificatePassword": "X"}})
        handler = _RecordingHandler([_success_login_response(), bad_cert])
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            with pytest.raises(EcoFlowAPIError):
                await get_mqtt_credentials("u@x.com", "pw", http_client=client)


# ---------------------------------------------------------------------------
# Client ID
# ---------------------------------------------------------------------------


class TestBuildClientId:
    def test_format_matches_android_prefix(self) -> None:
        client_id = build_client_id("12345")
        assert client_id.startswith("ANDROID_")
        assert client_id.endswith("_12345")
        # UUID is the middle segment — must be >18 chars (broker requirement).
        middle = client_id[len("ANDROID_") : -len("_12345")]
        assert len(middle) > 18

    def test_two_calls_produce_distinct_ids(self) -> None:
        # The UUID4 is fresh each call — collisions would confuse the
        # broker's per-client session tracking.
        a = build_client_id("1")
        b = build_client_id("1")
        assert a != b

    def test_middle_segment_is_32_hex_upper_no_dashes(self) -> None:
        # Citation: tolwi's
        # ``custom_components/ecoflow_cloud/api/private_api.py:57`` uses
        # ``uuid.random_uuid_hex().upper()`` which produces a 32-char
        # upper-hex string with NO dashes. Our previous format included
        # dashes (``uuid.uuid4()``); a regression would silently break
        # the byte-shape parity with the working tolwi client.
        client_id = build_client_id("12345")
        middle = client_id[len("ANDROID_") : -len("_12345")]
        assert len(middle) == 32, middle
        assert "-" not in middle, middle
        # All chars are upper-hex.
        assert all(c in "0123456789ABCDEF" for c in middle), middle


# ---------------------------------------------------------------------------
# anyio backend
# ---------------------------------------------------------------------------


@pytest.fixture
def anyio_backend() -> str:
    """Restrict anyio to asyncio so we don't pull trio into the test env."""
    return "asyncio"
