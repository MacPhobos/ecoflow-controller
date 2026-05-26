"""EcoFlow consumer-app MQTT credential negotiation.

The DELTA 3 Plus (D361 series) blocks the IoT Open API ``/quota/all``
endpoint that the REST flow in :mod:`ecoflow_delta.client` uses. The
working alternative is the consumer-app MQTT broker, but its credentials
are not the developer Access/Secret key pair — they are short-lived
per-user MQTT credentials handed out by a two-step REST flow that the
mobile app uses on every cold start.

Step 1: ``POST /auth/login`` with the user's email + base64-encoded
password ("Step 1" headers below mimic the mobile-app User-Agent so the
backend doesn't 403 us). The response carries an opaque ``token`` and
the numeric ``user.userId``.

Step 2: ``GET /iot-auth/app/certification?userId=<userId>`` with
``Authorization: Bearer <token>``. The response carries the MQTT
credentials:

* ``certificateAccount`` — MQTT username (long opaque string).
* ``certificatePassword`` — MQTT password (long opaque string).
* ``url`` / ``port`` / ``protocol`` — usually
  ``mqtt-e.ecoflow.com`` / 8883 / ``mqtts`` but always read from the
  response, never hard-coded.

The MQTT client identifier must be derived per-connection from the user
ID; see :func:`build_client_id`.

This module is intentionally a thin wrapper around :mod:`httpx`. It is
**async**, matching the rest of the MQTT path. The existing REST client
remains synchronous; we don't unify the two because they have different
lifecycle requirements (the REST client is one-shot per command, the MQTT
client is long-lived).
"""

from __future__ import annotations

import base64
import logging
import uuid
from dataclasses import dataclass

import httpx

from .errors import EcoFlowAPIError, EcoFlowAuthError

logger = logging.getLogger(__name__)

# Consumer-app endpoints. These differ from the IoT Open API base used by
# client.py — the consumer flow always goes to api.ecoflow.com regardless
# of region (the mobile app picks region via account profile).
_CONSUMER_LOGIN_URL = "https://api.ecoflow.com/auth/login"
_CONSUMER_CERT_URL = "https://api.ecoflow.com/iot-auth/app/certification"

# Mobile-app User-Agent headers. The backend appears tolerant of stale
# version strings but rejects requests with no platform/version metadata
# at all, so we send a plausible mid-2024 Android profile. The explicit
# ``user-agent`` matches upstream's ``okhttp/3.14.9`` — without it httpx
# defaults to ``python-httpx/<ver>`` which is a more obvious "this is not
# the mobile app" signal that some EcoFlow edges may eventually flag.
_CONSUMER_LOGIN_HEADERS = {
    "lang": "de-de",
    "platform": "android",
    "sysversion": "11",
    "version": "4.1.2.02",
    "phonemodel": "SM-X200",
    "content-type": "application/json",
    "user-agent": "okhttp/3.14.9",
}

# Defaults for the MQTT broker URL/port — overridden by the cert response,
# but used if (somehow) the response is missing those keys.
_DEFAULT_MQTT_HOST = "mqtt-e.ecoflow.com"
_DEFAULT_MQTT_PORT = 8883
_DEFAULT_MQTT_PROTOCOL = "mqtts"

_HTTP_TIMEOUT_SECONDS = 30.0


# ---------------------------------------------------------------------------
# Result dataclass
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class MqttCredentials:
    """The five pieces of state we need to open an MQTT connection."""

    host: str
    port: int
    protocol: str
    username: str
    password: str
    user_id: str

    def url(self) -> str:
        """Human-friendly URL form used in log messages."""
        return f"{self.protocol}://{self.host}:{self.port}"


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


async def get_mqtt_credentials(
    email: str,
    password: str,
    *,
    http_client: httpx.AsyncClient | None = None,
) -> MqttCredentials:
    """Run the two-step consumer login + certification flow.

    Parameters
    ----------
    email:
        Email address of the EcoFlow consumer account that owns the device.
    password:
        Plaintext password. We base64-encode it before sending — EcoFlow
        does *not* hash it; the wire-level encoding is a literal
        ``base64(utf8(password))``.
    http_client:
        Optional pre-built :class:`httpx.AsyncClient` to reuse. If ``None``
        we open one for the duration of the call and close it before
        returning. Passing one in is useful for tests that want to mock
        the HTTP layer.

    Raises
    ------
    EcoFlowAuthError
        If the login or certificate request returns an authentication
        failure (4xx with no useful body, or ``code != "0"`` with a
        message indicating bad credentials).
    EcoFlowAPIError
        On other API-shape problems (non-JSON, missing fields, etc.).
    """
    own_client = http_client is None
    client = http_client or httpx.AsyncClient(timeout=_HTTP_TIMEOUT_SECONDS)
    try:
        token, user_id = await _login(client, email, password)
        host, port, protocol, username, mqtt_password = await _fetch_certificate(
            client, token, user_id
        )
    finally:
        if own_client:
            await client.aclose()

    return MqttCredentials(
        host=host,
        port=port,
        protocol=protocol,
        username=username,
        password=mqtt_password,
        user_id=user_id,
    )


def build_client_id(user_id: str) -> str:
    """Construct a unique MQTT client identifier for this connection.

    Format matches the upstream tolwi (hassio-ecoflow-cloud) adapter:
    ``ANDROID_<32-hex-upper>_<user_id>``. Citation:
    ``custom_components/ecoflow_cloud/api/private_api.py:57`` ::

        self.mqtt_info.client_id = (
            f"ANDROID_{str(uuid.random_uuid_hex()).upper()}_{self.user_id}"
        )

    where ``random_uuid_hex()`` is Home Assistant's helper that returns
    a 32-character hex string (the same as ``uuid.uuid4().hex``). We
    explicitly ``.upper()`` to keep the byte-for-byte parity with the
    working tolwi client — the EcoFlow broker has not been observed to
    reject lowercase UUIDs, but we have no reason to test that with our
    activation hypothesis on the line.

    Per the upstream comment, each of (clientId, username, password) must
    be longer than 18 characters or the broker rejects the CONNECT. A
    32-hex-upper segment is 32 chars so this is satisfied by
    construction; we keep the user_id suffix to aid debugging on the
    broker side.
    """
    return f"ANDROID_{uuid.uuid4().hex.upper()}_{user_id}"


# ---------------------------------------------------------------------------
# Internals
# ---------------------------------------------------------------------------


async def _login(
    client: httpx.AsyncClient,
    email: str,
    password: str,
) -> tuple[str, str]:
    """Step 1 — exchange email/password for ``(token, user_id)``."""
    encoded_password = base64.b64encode(password.encode("utf-8")).decode("ascii")
    body = {
        "appVersion": "4.1.2.02",
        "email": email,
        "os": "android",
        "osVersion": "30",
        "password": encoded_password,
        "scene": "IOT_APP",
        "userType": "ECOFLOW",
    }

    try:
        response = await client.post(
            _CONSUMER_LOGIN_URL,
            headers=_CONSUMER_LOGIN_HEADERS,
            json=body,
        )
    except httpx.HTTPError as exc:
        # Don't echo the body — it has the (encoded) password.
        raise EcoFlowAPIError(f"EcoFlow consumer login HTTP error: {exc}") from exc

    payload = _expect_envelope(response, where="consumer login")
    data = payload.get("data")
    if not isinstance(data, dict):
        raise EcoFlowAPIError("EcoFlow login response missing 'data' object")

    token = data.get("token")
    user = data.get("user")
    if not isinstance(token, str) or not token:
        raise EcoFlowAuthError("EcoFlow login response missing 'token' — check credentials")
    if not isinstance(user, dict):
        raise EcoFlowAPIError("EcoFlow login response missing 'user' object")

    user_id_raw = user.get("userId")
    if user_id_raw is None:
        raise EcoFlowAPIError("EcoFlow login response missing 'user.userId'")

    return token, str(user_id_raw)


async def _fetch_certificate(
    client: httpx.AsyncClient,
    token: str,
    user_id: str,
) -> tuple[str, int, str, str, str]:
    """Step 2 — exchange ``token`` + ``user_id`` for MQTT credentials.

    Returns ``(host, port, protocol, username, password)``.
    """
    headers = {"Authorization": f"Bearer {token}"}
    try:
        response = await client.get(
            _CONSUMER_CERT_URL,
            headers=headers,
            params={"userId": user_id},
        )
    except httpx.HTTPError as exc:
        raise EcoFlowAPIError(f"EcoFlow certification HTTP error: {exc}") from exc

    payload = _expect_envelope(response, where="certification")
    data = payload.get("data")
    if not isinstance(data, dict):
        raise EcoFlowAPIError("EcoFlow certification response missing 'data' object")

    cert_account = data.get("certificateAccount")
    cert_password = data.get("certificatePassword")
    if not isinstance(cert_account, str) or not cert_account:
        raise EcoFlowAPIError("EcoFlow certification missing 'certificateAccount'")
    if not isinstance(cert_password, str) or not cert_password:
        raise EcoFlowAPIError("EcoFlow certification missing 'certificatePassword'")

    host = _coerce_str(data.get("url"), _DEFAULT_MQTT_HOST)
    port = _coerce_int(data.get("port"), _DEFAULT_MQTT_PORT)
    protocol = _coerce_str(data.get("protocol"), _DEFAULT_MQTT_PROTOCOL)

    return host, port, protocol, cert_account, cert_password


def _expect_envelope(response: httpx.Response, *, where: str) -> dict[str, object]:
    """Validate the standard EcoFlow ``{code, message, data}`` envelope.

    Raises :class:`EcoFlowAuthError` on 401/403 (credential rejection),
    :class:`EcoFlowAPIError` for any other parse / shape / code error.
    """
    if response.status_code in (401, 403):
        raise EcoFlowAuthError(
            f"EcoFlow rejected credentials during {where} (HTTP {response.status_code})"
        )

    try:
        payload = response.json()
    except ValueError as exc:
        raise EcoFlowAPIError(f"non-JSON {where} response (status={response.status_code})") from exc

    if not isinstance(payload, dict):
        raise EcoFlowAPIError(f"unexpected {where} response shape: not a JSON object")

    code = payload.get("code")
    code_str = str(code) if code is not None else None
    message = str(payload.get("message", ""))

    # Be tolerant of leading/trailing whitespace in code strings — observed
    # historically with some EcoFlow regional endpoints.
    if code_str is not None and code_str.strip() != "0":
        raise EcoFlowAPIError(
            f"EcoFlow {where} returned code={code_str}: {message or 'unknown'}",
            code=code_str,
        )
    if response.status_code >= 400:
        raise EcoFlowAPIError(
            f"EcoFlow {where} HTTP {response.status_code}: {message or 'unknown'}",
            code=code_str,
        )

    return payload


def _coerce_str(value: object, default: str) -> str:
    if isinstance(value, str) and value:
        return value
    return default


def _coerce_int(value: object, default: int) -> int:
    if isinstance(value, bool):
        return default  # bool is an int subclass; refuse it
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return default
    return default
