"""Async MQTT client for EcoFlow DELTA 3 Plus telemetry.

Connects to the consumer-app MQTT broker (the same one the EcoFlow mobile
app uses), subscribes to the relevant telemetry topics, and yields
decoded :class:`~ecoflow_delta.mqtt_decode.DecodedMessage` objects as
they arrive.

Topic strategy (mirrors upstream ``createSubscribeTopics`` in
``foxthefox/ioBroker.ecoflow-mqtt/lib/ecoflow_utils.js``):

* ``/app/device/property/<SN>`` — unsolicited push from the device.
  Quiet when the device is idle; this is why a passive listen against
  an idle device times out.
* ``/app/<userId>/<SN>/thing/property/get_reply`` — the reply topic
  for the ``latestQuotas`` request we publish on connect. Carries the
  full state snapshot a fresh listener actually wants.
* ``/app/<userId>/<SN>/thing/property/set_reply`` — subscribed only
  because it shares the same envelope shape and is harmless; if a
  future EcoFlow change starts pushing updates here we'll see them.

Publish strategy: immediately after subscribing, publish a
protobuf-encoded ``latestQuotas`` request to
``/app/<userId>/<SN>/thing/property/get``. Without this active request
the broker does not send anything against an idle device.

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
from collections import Counter
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

import aiomqtt

from .mqtt_auth import MqttCredentials, build_client_id
from .mqtt_decode import DecodedMessage, decode_envelope, encode_latest_quotas_request

logger = logging.getLogger(__name__)

# Topic templates. Format mirrors upstream exactly — see the docstring.
_PROPERTY_TOPIC_TEMPLATE = "/app/device/property/{sn}"
_GET_TOPIC_TEMPLATE = "/app/{user_id}/{sn}/thing/property/get"
_GET_REPLY_TOPIC_TEMPLATE = "/app/{user_id}/{sn}/thing/property/get_reply"
_SET_REPLY_TOPIC_TEMPLATE = "/app/{user_id}/{sn}/thing/property/set_reply"

# Wildcard used by --debug to capture *everything* the broker sends for
# this user. MQTT 3.1.1 ``#`` matches one-or-more topic levels; combined
# with the ``/app/<user_id>`` prefix this gives us the per-account
# universe without spilling into other accounts' traffic.
_USER_WILDCARD_TEMPLATE = "/app/{user_id}/#"

_KEEPALIVE_SECONDS = 60

# MQTT QoS for the latestQuotas publish. Upstream uses 0 (fire-and-forget)
# which is appropriate because the broker either delivers the snapshot
# back on /get_reply or it doesn't — there's no useful retry semantics
# we'd gain from QoS 1.
_REQUEST_QOS = 0


def property_topic(device_sn: str) -> str:
    """Return the unsolicited-push telemetry topic for ``device_sn``."""
    return _PROPERTY_TOPIC_TEMPLATE.format(sn=device_sn)


def get_topic(user_id: str, device_sn: str) -> str:
    """Return the ``/thing/property/get`` topic we publish requests to."""
    return _GET_TOPIC_TEMPLATE.format(user_id=user_id, sn=device_sn)


def get_reply_topic(user_id: str, device_sn: str) -> str:
    """Return the ``/thing/property/get_reply`` topic for active-request replies."""
    return _GET_REPLY_TOPIC_TEMPLATE.format(user_id=user_id, sn=device_sn)


def set_reply_topic(user_id: str, device_sn: str) -> str:
    """Return the ``/thing/property/set_reply`` topic (subscribed defensively)."""
    return _SET_REPLY_TOPIC_TEMPLATE.format(user_id=user_id, sn=device_sn)


def user_wildcard_topic(user_id: str) -> str:
    """Return the ``/app/<user_id>/#`` wildcard used in --debug mode."""
    return _USER_WILDCARD_TEMPLATE.format(user_id=user_id)


@dataclass
class StreamStats:
    """Mutable counters describing what arrived on the wire.

    The CLI inspects this dataclass when telemetry times out so the user
    gets actionable diagnostics ("broker is silent" vs "broker is talking
    but only on topics we don't decode") instead of a bare timeout.
    """

    # Counts indexed by full topic string. We use a Counter rather than
    # a plain dict so the timeout-error renderer can call .most_common().
    topic_counts: Counter[str] = field(default_factory=Counter)

    # Did we successfully publish a latestQuotas request? Knowing this
    # tells the user whether "no telemetry" means "request never went
    # out" vs "request went out and was ignored".
    request_published: bool = False

    @property
    def total_messages(self) -> int:
        return sum(self.topic_counts.values())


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
    *,
    request_latest_quotas: bool = True,
    debug_wildcard: bool = False,
    stats: StreamStats | None = None,
    on_raw_message: Callable[[str, int], None] | None = None,
) -> AsyncGenerator[DecodedMessage, None]:
    """Async-generate decoded telemetry messages for ``device_sn``.

    Connects, subscribes to the relevant topics, optionally publishes a
    ``latestQuotas`` request to force a fresh state snapshot, then yields
    one :class:`DecodedMessage` per inner header in each received envelope.

    Parameters
    ----------
    credentials:
        Per-user MQTT credentials from :func:`mqtt_auth.get_mqtt_credentials`.
    device_sn:
        Target device serial number.
    request_latest_quotas:
        When ``True`` (the default), publish a ``latestQuotas`` request
        right after subscribing. This is required for any device that
        isn't actively pushing telemetry of its own accord; without it
        an idle device produces zero traffic and the stream looks dead.
    debug_wildcard:
        When ``True``, additionally subscribe to ``/app/<userId>/#`` so
        the caller can see every message the broker sends for this user
        (not just the ones we'd normally route). Combine with
        ``on_raw_message`` to log them.
    stats:
        Optional mutable :class:`StreamStats` the caller passes in to
        observe topic-by-topic counts and whether the request publish
        succeeded. Useful for surfacing diagnostics in a timeout path.
    on_raw_message:
        Optional callback ``(topic, payload_len_bytes) -> None`` fired
        for every received MQTT message *before* decode. Used by the
        CLI's --debug mode to log every topic touched.

    Notes
    -----
    Caller is responsible for breaking out of the loop (via ``break``,
    ``asyncio.timeout``, etc.) — this function will otherwise run forever.

    On disconnect (network blip, broker reboot) the underlying
    ``aiomqtt.MqttError`` propagates out so the caller can decide whether
    to retry. Wrapping in a higher-level retry/backoff is left to the
    CLI / poller layer because the right behavior depends on whether the
    caller is one-shot or long-running.
    """
    user_id = credentials.user_id
    push_topic = property_topic(device_sn)
    reply_topic = get_reply_topic(user_id, device_sn)
    set_reply = set_reply_topic(user_id, device_sn)
    publish_topic = get_topic(user_id, device_sn)

    async with open_mqtt_client(credentials) as client:
        # Subscribe BEFORE publishing the request — otherwise the reply
        # can race past our subscription and disappear.
        await client.subscribe(push_topic)
        await client.subscribe(reply_topic)
        await client.subscribe(set_reply)
        logger.info("subscribed to %s, %s, %s", push_topic, reply_topic, set_reply)

        if debug_wildcard:
            wildcard = user_wildcard_topic(user_id)
            await client.subscribe(wildcard)
            logger.info("debug: also subscribed to wildcard %s", wildcard)

        if request_latest_quotas:
            request_payload = encode_latest_quotas_request()
            logger.info(
                "publishing latestQuotas request to %s (%d bytes, first 32 hex=%s)",
                publish_topic,
                len(request_payload),
                request_payload[:32].hex(),
            )
            try:
                await client.publish(publish_topic, request_payload, qos=_REQUEST_QOS)
                if stats is not None:
                    stats.request_published = True
            except aiomqtt.MqttError as exc:
                # Don't kill the stream just because the request publish
                # failed — there's a chance the device is actively pushing
                # anyway, and the listener should still get those.
                logger.warning("latestQuotas publish failed: %s", exc)

        async for message in client.messages:
            # Track every received message so a timeout-diagnostic can
            # report what (if anything) we DID see. This is intentionally
            # before the bytes-vs-other dispatch — even non-binary frames
            # tell the user the broker is reachable.
            topic_str = str(message.topic)
            if stats is not None:
                stats.topic_counts[topic_str] += 1

            # message.payload is `bytes | bytearray | str | int | float | None`
            # per aiomqtt. We only care about bytes — anything else is a
            # broker misconfiguration we shouldn't try to paper over.
            payload = message.payload
            payload_len = len(payload) if isinstance(payload, bytes | bytearray) else 0
            if on_raw_message is not None:
                on_raw_message(topic_str, payload_len)

            if not isinstance(payload, bytes | bytearray):
                logger.debug(
                    "ignoring non-binary MQTT payload on %s: type=%s",
                    topic_str,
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
