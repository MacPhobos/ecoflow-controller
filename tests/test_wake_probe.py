"""Tests for :func:`iot_open_wake_probe`.

The wake probe is a deliberately "best-effort" call: we expect failure
cases (HTTP 422 with EcoFlow's ``code != "0"`` envelope is the documented
DELTA 3 Plus response for ``/quota/all``) and we want to know what
happened, not raise. These tests pin that contract by feeding the
function three response shapes through ``httpx.MockTransport``:

* HTTP 200 with the standard success envelope.
* HTTP 422 with the standard error envelope (the actual DELTA 3 Plus
  case).
* A transport-level network error.

The success of the wake probe (does it actually re-activate an idle
device cloud-side?) is the OPEN QUESTION the user is going to test in
the field. These tests only verify our reporting of the outcome.
"""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from ecoflow_delta.client import WakeProbeResult, iot_open_wake_probe
from ecoflow_delta.config import Settings


def _settings_with_keys() -> Settings:
    """Build a Settings instance carrying dummy creds.

    We don't go through env vars because the test environment may or
    may not have ECOFLOW_* set, and we want the test to be reproducible
    regardless.
    """
    return Settings(
        access_key=SecretStr("AKID"),
        secret_key=SecretStr("SECRET"),
    )


class _Handler:
    """Capture the request and return a pre-built response."""

    def __init__(self, response: httpx.Response | Exception) -> None:
        self._response = response
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if isinstance(self._response, Exception):
            raise self._response
        return self._response


def _json_response(payload: dict[str, Any], status: int = 200) -> httpx.Response:
    return httpx.Response(
        status, content=json.dumps(payload), headers={"content-type": "application/json"}
    )


class TestIotOpenWakeProbe:
    def test_http_200_success_envelope(self) -> None:
        # The "happy path" — even though the user expects 422 from a
        # real DELTA 3 Plus, other devices return 200 here, and we want
        # the probe to handle the happy case cleanly.
        handler = _Handler(
            _json_response({"code": "0", "message": "Success", "data": {"params": {}}})
        )
        client = httpx.Client(
            transport=httpx.MockTransport(handler),
            base_url="https://api.ecoflow.com",
        )

        result = iot_open_wake_probe(_settings_with_keys(), "SN1234", http_client=client)

        assert isinstance(result, WakeProbeResult)
        assert result.succeeded is True
        # ``code`` is whatever the envelope had — could be str or int
        # depending on EcoFlow firmware. The assertion just checks
        # round-trip integrity.
        assert result.code in ("0", 0)
        assert result.message == "Success"
        assert result.latency_ms >= 0

        # The probe URL must match the wake-probe path exactly so we
        # don't accidentally call a different endpoint.
        req = handler.requests[0]
        assert "/iot-open/sign/device/quota/all" in str(req.url)
        assert "sn=SN1234" in str(req.url)
        assert req.method == "GET"

    def test_http_422_ecoflow_error_envelope(self) -> None:
        # The DELTA 3 Plus case observed in the field: HTTP 422 with
        # an EcoFlow envelope carrying a non-zero code. The probe MUST
        # NOT raise; it must surface the failure as a result.
        handler = _Handler(
            _json_response(
                {
                    "code": "2010",
                    "message": "model not supported",
                    "data": None,
                },
                status=422,
            )
        )
        client = httpx.Client(
            transport=httpx.MockTransport(handler),
            base_url="https://api.ecoflow.com",
        )

        result = iot_open_wake_probe(_settings_with_keys(), "SN1234", http_client=client)

        assert result.succeeded is False  # HTTP 422 != 200
        assert result.code == "2010"  # carried through verbatim
        assert result.message == "model not supported"
        assert result.latency_ms >= 0

    def test_network_error_packaged_into_result(self) -> None:
        # A transport-level failure (DNS, connection refused, timeout,
        # etc.) must be caught and returned, not re-raised. The probe
        # is "best effort"; the caller already plans for it failing.
        handler = _Handler(httpx.ConnectError("connection refused"))
        client = httpx.Client(
            transport=httpx.MockTransport(handler),
            base_url="https://api.ecoflow.com",
        )

        result = iot_open_wake_probe(_settings_with_keys(), "SN1234", http_client=client)

        assert result.succeeded is False
        assert result.code is None  # no envelope at all
        assert result.message is not None
        assert "network error" in result.message
        assert "connection refused" in result.message
        assert result.latency_ms >= 0

    def test_missing_credentials_packaged_into_result(self) -> None:
        # If access_key/secret_key aren't configured, the probe should
        # return a result with a config-error message instead of
        # propagating EcoFlowConfigError. Why: the wake-probe path is
        # specifically designed for "fire and forget; tell me what
        # happened" semantics, and a config error is exactly the kind
        # of "didn't work, here's why" we want to surface in the
        # diagnostic line rather than crash the CLI before MQTT runs.
        settings_no_keys = Settings(access_key=None, secret_key=None)
        client = httpx.Client(
            transport=httpx.MockTransport(_Handler(_json_response({"code": "0"}))),
            base_url="https://api.ecoflow.com",
        )

        result = iot_open_wake_probe(settings_no_keys, "SN1234", http_client=client)

        assert result.succeeded is False
        assert result.code is None
        assert result.message is not None
        assert "config error" in result.message
        assert result.latency_ms >= 0

    def test_non_json_body_falls_through_gracefully(self) -> None:
        # If the server returns a 500 with HTML or plain text, json()
        # raises and we record the status code in the message.
        handler = _Handler(
            httpx.Response(
                500,
                content=b"<html>internal server error</html>",
                headers={"content-type": "text/html"},
            )
        )
        client = httpx.Client(
            transport=httpx.MockTransport(handler),
            base_url="https://api.ecoflow.com",
        )

        result = iot_open_wake_probe(_settings_with_keys(), "SN1234", http_client=client)

        assert result.succeeded is False
        assert result.code is None
        # The message reports the HTTP status so the operator can tell
        # apart 422-with-envelope from 500-with-html at a glance.
        assert result.message is not None
        assert "500" in result.message

    def test_creates_and_closes_its_own_client_when_none_passed(self) -> None:
        # If the caller doesn't pass an http_client, the probe opens
        # one for the duration of the call and closes it. We can't
        # easily observe the close, but we CAN observe that calling
        # iot_open_wake_probe without an http_client doesn't raise.
        # This exercises the owns_client=True branch of the lifecycle.
        #
        # We patch httpx.Client to use MockTransport so no real socket
        # opens, then verify the result still came back well-formed.
        original_init = httpx.Client.__init__
        captured: dict[str, Any] = {}

        def patched_init(self: httpx.Client, *args: Any, **kwargs: Any) -> None:
            kwargs.setdefault(
                "transport",
                httpx.MockTransport(
                    lambda req: httpx.Response(
                        200,
                        content=json.dumps({"code": "0", "message": "ok"}).encode(),
                        headers={"content-type": "application/json"},
                    )
                ),
            )
            captured["called"] = True
            original_init(self, *args, **kwargs)

        try:
            httpx.Client.__init__ = patched_init  # type: ignore[method-assign]
            result = iot_open_wake_probe(_settings_with_keys(), "SN1234")
        finally:
            httpx.Client.__init__ = original_init  # type: ignore[method-assign]

        assert captured.get("called") is True
        assert result.succeeded is True
        assert result.code in ("0", 0)


@pytest.fixture
def anyio_backend() -> str:
    """Restrict anyio to asyncio."""
    return "asyncio"
