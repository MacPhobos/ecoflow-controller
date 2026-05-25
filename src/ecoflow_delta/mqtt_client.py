"""Async MQTT client for EcoFlow DELTA 3 Plus telemetry.

Connects to the consumer-app MQTT broker (the same one the EcoFlow mobile
app uses), subscribes to ``/app/device/property/<SN>``, and yields decoded
:class:`~ecoflow_delta.mqtt_decode.DecodedMessage` objects as they arrive.

Connection parameters (TLS, port, keepalive, etc.) follow the upstream
``foxthefox/ioBroker.ecoflow-mqtt`` adapter — see ``mqtt_decode.py`` for
the pinned commit. Specifically:

* MQTT protocol version 3.1.1 (broker rejects 5.0).
* TLS via the system CA bundle (no client cert, no pinning).
* Keepalive 60s, clean session true.
* Reconnect on disconnect: handled by the caller via the async-generator
  context — we don't auto-reconnect inside this module because the
  ``status`` use case is one-shot and reconnect logic would silently
  swallow real auth errors.
"""

from __future__ import annotations

import logging
import ssl
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager

import aiomqtt

from .mqtt_auth import MqttCredentials, build_client_id
from .mqtt_decode import DecodedMessage, decode_envelope

logger = logging.getLogger(__name__)

# The single read-only telemetry topic for unsolicited push messages.
# Format mirrors upstream: leading slash + device serial number.
_PROPERTY_TOPIC_TEMPLATE = "/app/device/property/{sn}"

_KEEPALIVE_SECONDS = 60


def property_topic(device_sn: str) -> str:
    """Return the MQTT topic that carries unsolicited telemetry for ``device_sn``."""
    return _PROPERTY_TOPIC_TEMPLATE.format(sn=device_sn)


@asynccontextmanager
async def open_mqtt_client(
    credentials: MqttCredentials,
) -> AsyncIterator[aiomqtt.Client]:
    """Open a connected MQTT client using the given credentials.

    The TLS context uses the system CA bundle by default. Protocol is
    pinned to MQTT 3.1.1 because the EcoFlow broker rejects 5.0 (verified
    against the upstream adapter and reproduced in field testing).
    """
    tls_context = ssl.create_default_context()

    client_id = build_client_id(credentials.user_id)
    logger.debug(
        "connecting to %s as client_id=%s (username=%s)",
        credentials.url(),
        client_id,
        credentials.username,
    )

    client = aiomqtt.Client(
        hostname=credentials.host,
        port=credentials.port,
        username=credentials.username,
        password=credentials.password,
        identifier=client_id,
        protocol=aiomqtt.ProtocolVersion.V311,
        tls_context=tls_context,
        keepalive=_KEEPALIVE_SECONDS,
        clean_session=True,
    )

    async with client:
        yield client


async def stream_telemetry(
    credentials: MqttCredentials,
    device_sn: str,
) -> AsyncGenerator[DecodedMessage, None]:
    """Async-generate decoded telemetry messages for ``device_sn``.

    Connects, subscribes to the property topic, and yields one
    :class:`DecodedMessage` per inner header in each received envelope.
    Caller is responsible for breaking out of the loop (via ``break``,
    ``asyncio.timeout``, etc.) — this function will otherwise run forever.

    On disconnect (network blip, broker reboot) the underlying
    ``aiomqtt.MqttError`` propagates out so the caller can decide whether
    to retry. Wrapping in a higher-level retry/backoff is left to the
    CLI / poller layer because the right behavior depends on whether the
    caller is one-shot or long-running.
    """
    topic = property_topic(device_sn)
    async with open_mqtt_client(credentials) as client:
        await client.subscribe(topic)
        logger.info("subscribed to %s", topic)
        async for message in client.messages:
            # message.payload is `bytes | bytearray | str | int | float | None`
            # per aiomqtt. We only care about bytes — anything else is a
            # broker misconfiguration we shouldn't try to paper over.
            payload = message.payload
            if not isinstance(payload, bytes | bytearray):
                logger.debug(
                    "ignoring non-binary MQTT payload on %s: type=%s",
                    message.topic,
                    type(payload).__name__,
                )
                continue
            try:
                for decoded in decode_envelope(bytes(payload)):
                    yield decoded
            except ValueError as exc:
                # decode_envelope only raises on envelope-level parse
                # failure (per-inner failures are already swallowed at
                # debug level). Log and continue so one bad message
                # doesn't terminate the stream.
                logger.warning("dropping malformed MQTT envelope: %s", exc)
