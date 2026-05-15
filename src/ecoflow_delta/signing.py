"""HMAC-SHA256 request signing for the EcoFlow IoT Open API.

Background
----------
The EcoFlow IoT Open API authenticates requests with a per-request HMAC
signature. Each request carries three headers in addition to ``sign``:

* ``accessKey`` — your developer access key.
* ``nonce``    — a random per-request string (6 digits is the typical example).
* ``timestamp`` — current Unix time in milliseconds.

The signature is built from:

1. The request parameters (query string for GET, JSON body for POST), flattened
   into ``dot.notation`` keys with array indices written as ``key[0]``.
2. ``accessKey``, ``nonce``, and ``timestamp`` are then merged *into* that
   flattened parameter map.
3. The merged map is sorted alphabetically by key (so e.g. ``accessKey``,
   ``nonce``, ``sn``, ``timestamp`` interleave naturally) and joined as
   ``k1=v1&k2=v2&...`` *without* URL encoding.
4. HMAC-SHA256 of the resulting string using ``secret_key`` as the key,
   returned as a lowercase hex digest.

Note: an earlier version of this module appended ``accessKey``/``nonce``/
``timestamp`` after the sorted user params instead of merging them in. That
worked for endpoints with no user params (``/iot-open/sign/device/list``)
because the resulting string happened to be identical, but failed for any
endpoint with parameters whose keys sort before/between the auth triple
(e.g. ``/quota/all?sn=...``, where ``sn`` belongs between ``nonce`` and
``timestamp``). The server rejected those requests with "signature is wrong".

References
----------
* https://developer.ecoflow.com — IoT Open API developer portal (global).
* https://developer-eu.ecoflow.com — EU portal (same scheme).

TODO
----
The exact handling of edge cases — booleans, ``None``, deeply nested arrays,
unicode keys — is not nailed down in the public docs. We make defensive
choices below (``None`` -> empty string, ``True`` -> ``"true"``) but these
should be re-verified against a known-good official example. See the
deliberately-skipped test in ``tests/test_signing.py`` for the placeholder.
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
    merge ``accessKey``, ``nonce``, and ``timestamp`` into the params map
    and then sort the whole thing alphabetically by key. The result is
    joined as ``k=v`` with ``&`` separators and *not* URL-encoded.

    User-supplied params named ``accessKey``, ``nonce``, or ``timestamp``
    would collide with the auth triple and silently corrupt the signature,
    so we reject them up-front with a :class:`ValueError`. In normal use
    this can't happen — the EcoFlow API has no documented endpoint that
    takes such parameters — but the check makes the failure mode loud
    rather than mysterious if it ever does.
    """
    collisions = [k for k in _AUTH_KEYS if k in params]
    if collisions:
        raise ValueError(
            "user-supplied params collide with EcoFlow auth headers: " + ", ".join(collisions)
        )

    merged: dict[str, str] = dict(params)
    merged["accessKey"] = access_key
    merged["nonce"] = nonce
    merged["timestamp"] = str(timestamp_ms)
    return "&".join(f"{k}={merged[k]}" for k in sorted(merged))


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

    return {
        "accessKey": access_key,
        "nonce": nonce,
        "timestamp": str(timestamp_ms),
        "sign": signature,
        "Content-Type": "application/json",
    }
