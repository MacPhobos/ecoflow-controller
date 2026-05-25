"""HTTP client for the EcoFlow IoT Open API.

This module wraps ``httpx`` with EcoFlow-specific concerns:

* HMAC request signing via :mod:`ecoflow_delta.signing`.
* Parsing the standard ``{"code": "0", "message": "...", "data": {...}}``
  envelope.
* Mapping HTTP and application error codes onto our :mod:`errors` hierarchy.

We deliberately keep this thin. Higher-level decisions (caching, retries,
sample saving) belong in the CLI layer.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from types import TracebackType
from typing import Any

import httpx

from .config import Settings
from .errors import (
    EcoFlowAPIError,
    EcoFlowAuthError,
    EcoFlowError,
)
from .models import EcoFlowDevice
from .signing import build_signed_headers

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Endpoint paths — verify against the current EcoFlow IoT Open API docs:
#   https://developer.ecoflow.com
#   https://developer-eu.ecoflow.com
# These paths reflect what the developer portal has published historically;
# if the API moves under a new prefix, update them here.
# ---------------------------------------------------------------------------
DEVICE_LIST_PATH = "/iot-open/sign/device/list"
QUOTA_ALL_PATH = "/iot-open/sign/device/quota/all"  # GET with `sn` query param

_DEFAULT_TIMEOUT_SECONDS = 30.0


class EcoFlowClient:
    """A thin signed-HTTP client over the EcoFlow IoT Open API."""

    def __init__(
        self,
        settings: Settings,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._settings = settings
        self._owns_http = http_client is None
        self._http = http_client or httpx.Client(
            base_url=settings.api_base_url,
            timeout=_DEFAULT_TIMEOUT_SECONDS,
        )

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def __enter__(self) -> EcoFlowClient:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_http:
            self._http.close()

    # ------------------------------------------------------------------
    # High-level operations
    # ------------------------------------------------------------------

    def list_devices(self) -> dict[str, Any]:
        """Return the raw parsed JSON envelope from the device-list endpoint."""
        return self._get(DEVICE_LIST_PATH)

    def get_device_quota_all(self, device_sn: str) -> dict[str, Any]:
        """Return the raw parsed JSON envelope from the quota-all endpoint."""
        return self._get(QUOTA_ALL_PATH, query={"sn": device_sn})

    # Convenience alias — kept so callers can read intent at the call site.
    def get_device_status(self, device_sn: str) -> dict[str, Any]:
        """Alias for :meth:`get_device_quota_all`."""
        return self.get_device_quota_all(device_sn)

    # ------------------------------------------------------------------
    # Mapping helpers
    # ------------------------------------------------------------------

    @staticmethod
    def device_from_list_entry(entry: dict[str, Any]) -> EcoFlowDevice:
        """Defensively convert one raw device entry into an :class:`EcoFlowDevice`.

        Real-world observation: the IoT Open API ``/device/list`` endpoint
        returns mixed shapes depending on the device. A DELTA 3 Plus
        currently returns just ``{"deviceName", "online", "sn"}``; a
        RIVER 2 Pro on the same account returns
        ``{"deviceName", "online", "productName", "sn"}``. Neither exposes
        a ``model`` or ``productType`` field, so the model column in the
        CLI table will legitimately be ``?`` until EcoFlow adds one or we
        introduce an SN-prefix lookup (which is out of v1 scope).

        Name resolution priority: ``productName`` > ``deviceName`` > ``name``.
        """
        sn = entry.get("sn") or entry.get("serialNumber") or ""
        name = entry.get("productName") or entry.get("deviceName") or entry.get("name")
        # Neither key is in the live payloads, but try both for forward-compat.
        model = entry.get("model") or entry.get("productType")
        online_raw = entry.get("online")
        if isinstance(online_raw, bool):
            online: bool | None = online_raw
        elif isinstance(online_raw, int | float):
            online = bool(online_raw)
        else:
            online = None

        return EcoFlowDevice(
            serial_number=str(sn),
            name=name if isinstance(name, str) else None,
            model=model if isinstance(model, str) else None,
            online=online,
            raw_json=entry,
        )

    # ------------------------------------------------------------------
    # Low-level
    # ------------------------------------------------------------------

    def _get(
        self,
        path: str,
        query: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        access_key, secret_key = self._settings.require_credentials()
        headers = build_signed_headers(
            access_key=access_key,
            secret_key=secret_key,
            method="GET",
            path=path,
            query=query,
        )
        try:
            response = self._http.get(path, params=query, headers=headers)
        except httpx.HTTPError as exc:
            # Don't leak headers (which contain our access key + signature).
            raise EcoFlowAPIError(f"HTTP request to {path} failed: {exc}") from exc

        return self._parse_envelope(response, path)

    @staticmethod
    def _parse_envelope(response: httpx.Response, path: str) -> dict[str, Any]:
        """Validate the EcoFlow response envelope.

        Returns the full parsed JSON object (so callers can inspect ``data``,
        ``code``, ``message`` as needed). Raises :class:`EcoFlowAuthError`
        on 401/403, :class:`EcoFlowAPIError` for everything else that isn't
        a clean ``code == "0"`` success.
        """
        if response.status_code in (401, 403):
            # Body intentionally not included verbatim — it may echo our
            # signing string or part of the request.
            raise EcoFlowAuthError(
                f"EcoFlow rejected credentials ({response.status_code}) for {path}"
            )

        try:
            payload = response.json()
        except ValueError as exc:
            raise EcoFlowAPIError(
                f"non-JSON response from {path} (status={response.status_code})"
            ) from exc

        if not isinstance(payload, dict):
            raise EcoFlowAPIError(f"unexpected response shape from {path}: not a JSON object")

        # EcoFlow returns code as either a string or an int depending on
        # the endpoint and (apparently) the firmware. Normalize.
        code = payload.get("code")
        code_str = str(code) if code is not None else None
        message = str(payload.get("message", ""))

        if response.status_code >= 400 or (code_str is not None and code_str != "0"):
            raise EcoFlowAPIError(
                f"EcoFlow API error from {path}: {message or 'unknown'}",
                code=code_str,
            )

        return payload


# ---------------------------------------------------------------------------
# Wake probe (experimental)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class WakeProbeResult:
    """Outcome of one IoT Open API wake-probe attempt.

    The probe is the developer-key-signed ``/iot-open/sign/device/quota/all``
    GET call. For DELTA 3 Plus units it usually returns a 422 with the
    standard EcoFlow envelope (``code != "0"``); for other models it may
    return real data. The interesting question — and the reason this is
    a separate flow from the regular REST client — is whether the call
    *itself*, regardless of return value, nudges the cloud into marking
    the device active for the consumer-app MQTT broker.

    Fields
    ------
    succeeded:
        HTTP status was 200. Note this is independent of the EcoFlow
        application-level ``code``; a 200 with ``code="2010"`` is still
        ``succeeded=True`` here because the request reached the server
        and was answered.
    code:
        The ``code`` field from the EcoFlow envelope, or ``None`` if the
        body wasn't a parseable JSON envelope (network error, non-JSON
        body, etc.).
    message:
        The ``message`` field from the EcoFlow envelope, or a short
        description of the transport-level failure mode if there was no
        envelope.
    latency_ms:
        Wall-clock time from request start to result, in milliseconds.
        Useful for distinguishing "API is slow today" from "API is
        instantly returning an error."
    """

    succeeded: bool
    code: int | str | None
    message: str | None
    latency_ms: float


# Path is intentionally hard-coded here (rather than imported from QUOTA_ALL_PATH)
# so a future refactor of the high-level client can't accidentally repoint the
# wake probe at a different endpoint. The probe IS the call to /quota/all by
# definition; if EcoFlow ever moves it, that's a deliberate code change.
_WAKE_PROBE_PATH = "/iot-open/sign/device/quota/all"


def iot_open_wake_probe(
    settings: Settings,
    device_sn: str,
    *,
    http_client: httpx.Client | None = None,
) -> WakeProbeResult:
    """Issue a signed IoT Open ``/quota/all`` call for its side effect.

    Unlike :meth:`EcoFlowClient.get_device_quota_all`, this never raises
    on application-level errors. The whole point of the probe is to know
    whether the call landed *and* what the cloud said about it — both
    "succeeded" and "failed in the expected way" are useful signals.

    The hypothesis being tested: even though DELTA 3 Plus units return
    422 here, the *act of issuing the developer-signed call* may serve
    as a wake-up signal that flips the device back into the "active"
    state the consumer-app MQTT broker requires. We don't know if this
    works. The user will test it by running the CLI with ``--wake-probe``
    and reporting what happens.

    Parameters
    ----------
    settings:
        Settings (carrying access_key / secret_key for the IoT Open
        signing flow).
    device_sn:
        Serial number to probe.
    http_client:
        Optional pre-built :class:`httpx.Client` to reuse. If ``None`` a
        fresh one is created and closed before returning.

    Returns
    -------
    WakeProbeResult
        Always returned — exceptions are caught and packaged. Inspect
        ``.succeeded`` for the HTTP-level outcome and ``.code`` for the
        EcoFlow application-level outcome.
    """
    owns_client = http_client is None
    client = http_client or httpx.Client(
        base_url=settings.api_base_url,
        timeout=_DEFAULT_TIMEOUT_SECONDS,
    )

    start = time.perf_counter()
    try:
        try:
            access_key, secret_key = settings.require_credentials()
        except EcoFlowError as exc:
            # Config-level failure — never even tried the wire. Capture
            # and return so the caller treats it like any other probe
            # outcome (the wake probe is "best effort" by design).
            latency_ms = (time.perf_counter() - start) * 1000
            return WakeProbeResult(
                succeeded=False,
                code=None,
                message=f"config error: {exc}",
                latency_ms=latency_ms,
            )

        query: dict[str, Any] = {"sn": device_sn}
        try:
            headers = build_signed_headers(
                access_key=access_key,
                secret_key=secret_key,
                method="GET",
                path=_WAKE_PROBE_PATH,
                query=query,
            )
            response = client.get(_WAKE_PROBE_PATH, params=query, headers=headers)
        except httpx.HTTPError as exc:
            latency_ms = (time.perf_counter() - start) * 1000
            return WakeProbeResult(
                succeeded=False,
                code=None,
                message=f"network error: {exc}",
                latency_ms=latency_ms,
            )

        latency_ms = (time.perf_counter() - start) * 1000
        succeeded = response.status_code == 200
        code: int | str | None = None
        message: str | None = None

        # Best-effort envelope parse — we don't raise here even if the
        # JSON is malformed; we just leave code/message at None.
        try:
            payload = response.json()
            if isinstance(payload, dict):
                raw_code = payload.get("code")
                if raw_code is not None:
                    code = raw_code if isinstance(raw_code, int | str) else str(raw_code)
                raw_msg = payload.get("message")
                if raw_msg is not None:
                    message = str(raw_msg)
        except (ValueError, TypeError):
            message = f"non-JSON body (status={response.status_code})"

        if not succeeded and message is None:
            # HTTP-level failure with no parseable body — synthesize a
            # short message so the diagnostic line stays informative.
            message = f"HTTP {response.status_code}"

        return WakeProbeResult(
            succeeded=succeeded,
            code=code,
            message=message,
            latency_ms=latency_ms,
        )
    finally:
        if owns_client:
            client.close()
