"""HMAC-SHA256 request signing for the EcoFlow IoT Open API.

Background
----------
The EcoFlow IoT Open API authenticates requests with a per-request HMAC
signature. Each request carries three auth headers plus ``sign``:

* ``accessKey``  — your developer access key.
* ``nonce``     — a random per-request string (5-7 digit number in practice).
* ``timestamp`` — current Unix time in milliseconds.

Verified scheme (matches the tolwi/hassio-ecoflow-cloud reference
implementation linked below, which is in active production use):

1. User-supplied parameters (query string for GET, JSON body for POST) are
   flattened to dotted-key form: nested dicts become ``a.b.c``, lists become
   ``items[0]``, ``items[1]``, etc. Per EcoFlow's docs the example shape is
   ``deviceInfo.id=1&deviceList[0].id=1&ids[0]=1&name=demo1``.
2. The flattened user params are sorted alphabetically by key and joined as
   ``k1=v1&k2=v2&...`` *without* URL encoding.
3. The three auth fields ``accessKey``, ``nonce``, ``timestamp`` are then
   appended **at the end, in that fixed order**, separated by ``&``. They
   are *not* sorted alphabetically with the user params.
4. HMAC-SHA256 of the resulting string using ``secret_key`` as the key,
   lowercase hex digest. That hex digest is sent in the ``sign`` header.

So for the ``/iot-open/sign/device/quota/all?sn=XYZ`` endpoint, the
canonical string is::

    sn=XYZ&accessKey=<AK>&nonce=<N>&timestamp=<TS>

And for the ``/iot-open/sign/device/list`` endpoint (no user params)::

    accessKey=<AK>&nonce=<N>&timestamp=<TS>

The previous round of this code attempted to merge the auth triple into
the params dict and sort everything together alphabetically. That produces
the *same* string for the empty-params case (because alphabetically
``accessKey < nonce < timestamp``), but a different one for any endpoint
with extra parameters — which is why ``device/list`` kept working through
both schemes while ``quota/all?sn=...`` was rejected with "signature is
wrong". The current code matches the verified reference.

References
----------
* tolwi/hassio-ecoflow-cloud (production-verified Python reference):
  https://github.com/tolwi/hassio-ecoflow-cloud/blob/main/custom_components/ecoflow_cloud/api/public_api.py
* EcoFlow IoT Open API developer portals (JS-rendered, no plain-text spec
  to cite, but the prose matches the scheme above):
  https://developer.ecoflow.com / https://developer-eu.ecoflow.com

Edge cases the docs don't formally specify
------------------------------------------
We choose conservative behavior (and the test suite pins each choice):

* ``None`` value -> empty string ("").
* ``True``/``False`` -> ``"true"``/``"false"``.
* User parameter keys that collide with the auth triple
  (``accessKey``/``nonce``/``timestamp``) are rejected with ``ValueError``
  because they would silently corrupt the signature.

These should be re-verified if EcoFlow ever ships a formal spec or worked
example we can pin against. See the deliberately-skipped placeholder test
in ``tests/test_signing.py``.
"""

from __future__ import annotations

import hashlib
import hmac
import secrets
import time
from collections.abc import Mapping
from typing import Any


def _stringify(value: Any) -> str:
    """Convert a scalar to the string form used in the signing payload.

    EcoFlow's docs don't formally specify this. We pick conservative
    representations that match what JSON would emit textually.
    """
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def flatten_params(
    data: Mapping[str, Any] | None,
    prefix: str = "",
) -> dict[str, str]:
    """Flatten nested dicts and lists into dotted-key form.

    Examples
    --------
    >>> flatten_params({"a": {"b": 1}})
    {'a.b': '1'}
    >>> flatten_params({"a": [10, 20]})
    {'a[0]': '10', 'a[1]': '20'}
    >>> flatten_params({"a": [{"b": 1}, {"b": 2}]})
    {'a[0].b': '1', 'a[1].b': '2'}

    ``None`` input returns an empty dict, which is convenient for GET
    requests with no query parameters.
    """
    if data is None:
        return {}
    result: dict[str, str] = {}
    _flatten_into(result, data, prefix)
    return result


def _flatten_into(out: dict[str, str], value: Any, prefix: str) -> None:
    if isinstance(value, Mapping):
        for k, v in value.items():
            key = f"{prefix}.{k}" if prefix else str(k)
            _flatten_into(out, v, key)
    elif isinstance(value, list | tuple):
        for i, v in enumerate(value):
            key = f"{prefix}[{i}]"
            _flatten_into(out, v, key)
    else:
        # Scalar leaf. An empty prefix here would mean someone called
        # flatten_params on a bare scalar — refuse silently rather than
        # producing a ""=... entry that breaks signing downstream.
        if prefix:
            out[prefix] = _stringify(value)


_AUTH_KEYS = ("accessKey", "nonce", "timestamp")


def build_signing_string(
    params: Mapping[str, str],
    access_key: str,
    nonce: str,
    timestamp_ms: int,
) -> str:
    """Assemble the canonical string that is fed to HMAC-SHA256.

    ``params`` must already be flattened (see :func:`flatten_params`). We
    sort the user params by key (ASCII order) and join them as
    ``k=v&k=v&...`` with no URL encoding, then append the auth triple
    ``&accessKey=<ak>&nonce=<n>&timestamp=<t>`` in that fixed order.

    User-supplied params named ``accessKey``, ``nonce``, or ``timestamp``
    would corrupt the signature and are rejected with :class:`ValueError`.
    The EcoFlow API has no documented endpoint that takes such params,
    so this is purely a guard against silent misuse.
    """
    collisions = [k for k in _AUTH_KEYS if k in params]
    if collisions:
        raise ValueError(
            "user-supplied params collide with EcoFlow auth headers: " + ", ".join(collisions)
        )

    sorted_params = "&".join(f"{k}={params[k]}" for k in sorted(params))
    auth = f"accessKey={access_key}&nonce={nonce}&timestamp={timestamp_ms}"
    if sorted_params:
        return f"{sorted_params}&{auth}"
    return auth


def compute_signature(signing_string: str, secret_key: str) -> str:
    """Return the lowercase hex HMAC-SHA256 digest of ``signing_string``."""
    return hmac.new(
        secret_key.encode("utf-8"),
        signing_string.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def _default_nonce() -> str:
    """Generate a 6-digit numeric nonce.

    EcoFlow's examples use a 6-digit random number. We use ``secrets`` so
    that an attacker cannot predict nonces and replay requests easily.
    """
    return str(secrets.randbelow(900_000) + 100_000)


def _default_timestamp_ms() -> int:
    """Return current Unix time in milliseconds as an int."""
    return int(time.time() * 1000)


def build_signed_headers(
    access_key: str,
    secret_key: str,
    method: str,
    path: str,
    query: dict[str, Any] | None = None,
    body: dict[str, Any] | None = None,
    nonce: str | None = None,
    timestamp_ms: int | None = None,
) -> dict[str, str]:
    """Return the full header dict for a signed EcoFlow IoT Open API request.

    Parameters
    ----------
    access_key, secret_key:
        Your EcoFlow developer credentials.
    method:
        HTTP verb (``"GET"``, ``"POST"`` ...). Accepted for API symmetry;
        EcoFlow's signing scheme does *not* include the method directly.
    path:
        URL path. Accepted for the same reason; not part of the signing
        string today, but if EcoFlow ever changes the scheme we want this
        function to be the single place to update.
    query, body:
        At most one of these is normally supplied. For GET requests, sign
        the query params; for POST/PUT, sign the request body. If both are
        passed they are merged with body taking precedence (this is a
        defensive choice; EcoFlow does not document this case).
    nonce, timestamp_ms:
        Defaults are a random 6-digit nonce and the current wall clock.
        Both are exposed so tests can pin them.
    """
    del method, path  # not part of the current signing scheme

    if nonce is None:
        nonce = _default_nonce()
    if timestamp_ms is None:
        timestamp_ms = _default_timestamp_ms()

    merged: dict[str, Any] = {}
    if query:
        merged.update(query)
    if body:
        merged.update(body)

    flat = flatten_params(merged)
    signing_string = build_signing_string(flat, access_key, nonce, timestamp_ms)
    signature = compute_signature(signing_string, secret_key)

    # NOTE: we deliberately do *not* include Content-Type here. The tolwi
    # reference implementation omits it on GET, and including it on GET
    # was not observed to matter for list_devices, but we match the
    # reference to keep the live request bytes identical.
    return {
        "accessKey": access_key,
        "nonce": nonce,
        "timestamp": str(timestamp_ms),
        "sign": signature,
    }
