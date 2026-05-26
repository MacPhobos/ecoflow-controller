"""Async MQTT client for EcoFlow DELTA 3 Plus telemetry.

Connects to the consumer-app MQTT broker (the same one the EcoFlow mobile
app uses), subscribes to the relevant telemetry topics, and yields
decoded :class:`~ecoflow_delta.mqtt_decode.DecodedMessage` objects as
they arrive.

Topic strategy (mirrors upstream ``createSubscribeTopics`` in
``foxthefox/ioBroker.ecoflow-mqtt/lib/ecoflow_utils.js`` lines 2556-2572
exactly — all five per-device topics, including the outbound ``/get``
and ``/set``):

* ``/app/device/property/<SN>`` — unsolicited push from the device.
  Quiet when the device is idle; this is why a passive listen against
  an idle device times out.
* ``/app/<userId>/<SN>/thing/property/get_reply`` — the reply topic
  for the ``latestQuotas`` request we publish on connect. Carries the
  full state snapshot a fresh listener actually wants.
* ``/app/<userId>/<SN>/thing/property/set_reply`` — subscribed only
  because it shares the same envelope shape and is harmless; if a
  future EcoFlow change starts pushing updates here we'll see them.
* ``/app/<userId>/<SN>/thing/property/get`` — unusual to subscribe to
  an outbound topic, but upstream does it. Cheap and lets us observe
  our own publishes echo back (some brokers do that) plus anything
  another client on the same userId publishes.
* ``/app/<userId>/<SN>/thing/property/set`` — same reasoning as
  ``/get`` above. Both are zero-cost if the broker never publishes on
  them; if it does, we'd want to see it.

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

import asyncio
import contextlib
import logging
import ssl
import time
from collections import Counter
from collections.abc import AsyncGenerator, AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Literal

import aiomqtt

from .json_request import (
    DecodedJsonReply,
    decode_json_get_reply,
    encode_json_quota_request,
)
from .mqtt_auth import MqttCredentials, build_client_id
from .mqtt_decode import DecodedMessage, decode_envelope, encode_latest_quotas_request

# Public alias for the request-format selector. Mirrors the CLI flag
# ``--request-format`` and is plumbed through ``stream_telemetry``.
RequestFormat = Literal["json", "protobuf"]

# Set of topic suffixes that carry OUTBOUND requests (i.e. our own
# publishes echo'd back by the broker, or commands another client sent).
# Per EcoFlow's convention, replies always land on ``…/get_reply`` and
# ``…/set_reply``. Messages arriving on bare ``/get`` or ``/set`` are
# therefore requests, not replies, and must NOT be fed to the reply
# decoder — doing so would cause the JSON decoder to see our own
# ``latestQuotas`` request echoed back, find no ``data`` key, and
# (incorrectly) raise a ``JsonOfflineMarker``.
#
# Implementation note: we match by *suffix* rather than a full topic
# string because ``stream_telemetry`` builds the topic strings
# dynamically from user_id / device_sn at connection time. Using the
# compile-time module constants (``_GET_TOPIC_TEMPLATE`` etc.) would
# require passing the instantiated topic strings through here, which
# would entangle the filter with the subscription setup. Suffix matching
# is simpler, more readable, and resilient to future topic renaming — the
# ``/get`` vs ``/get_reply`` distinction is stable EcoFlow convention.
_ECHO_TOPIC_SUFFIXES: frozenset[str] = frozenset({"/thing/property/get", "/thing/property/set"})

logger = logging.getLogger(__name__)

# Topic templates. Format mirrors upstream exactly — see the docstring.
_PROPERTY_TOPIC_TEMPLATE = "/app/device/property/{sn}"
_GET_TOPIC_TEMPLATE = "/app/{user_id}/{sn}/thing/property/get"
_GET_REPLY_TOPIC_TEMPLATE = "/app/{user_id}/{sn}/thing/property/get_reply"
_SET_TOPIC_TEMPLATE = "/app/{user_id}/{sn}/thing/property/set"
_SET_REPLY_TOPIC_TEMPLATE = "/app/{user_id}/{sn}/thing/property/set_reply"

# Wildcard used by --debug to capture *everything* the broker sends for
# this user. MQTT 3.1.1 ``#`` matches one-or-more topic levels; combined
# with the ``/app/<user_id>`` prefix this gives us the per-account
# universe without spilling into other accounts' traffic.
_USER_WILDCARD_TEMPLATE = "/app/{user_id}/#"

# Keepalive matches the tolwi hassio-ecoflow-cloud adapter exactly
# (``api/ecoflow_mqtt.py:47`` —
# ``self.__client.connect(..., keepalive=15)``). The shorter window keeps
# the broker's per-session keepalive timer well within EcoFlow's observed
# 30-60s NAT-rebind window; the previous 60s value occasionally lost the
# session to a silent close that we wouldn't notice until the next
# publish raised. Both values are within MQTT 3.1.1's legal range so the
# change is functionally safe and lets us reproduce a known-good
# wire-level cadence.
_KEEPALIVE_SECONDS = 15

# MQTT QoS for the latestQuotas publish. We match tolwi
# (``api/ecoflow_mqtt.py:119`` — ``self.__client.publish(topic, message, 1)``)
# at QoS 1. The original 0 (fire-and-forget) made it impossible to
# distinguish "request never left the box" from "request reached the
# broker and the broker decided not to forward it" — both showed up as
# silence. QoS 1's PUBACK confirms the former; if the broker is then
# silent, the failure is downstream of the broker, which is exactly the
# signal the timeout-diagnostic needs.
_REQUEST_QOS = 1


def property_topic(device_sn: str) -> str:
    """Return the unsolicited-push telemetry topic for ``device_sn``."""
    return _PROPERTY_TOPIC_TEMPLATE.format(sn=device_sn)


def get_topic(user_id: str, device_sn: str) -> str:
    """Return the ``/thing/property/get`` topic we publish requests to."""
    return _GET_TOPIC_TEMPLATE.format(user_id=user_id, sn=device_sn)


def get_reply_topic(user_id: str, device_sn: str) -> str:
    """Return the ``/thing/property/get_reply`` topic for active-request replies."""
    return _GET_REPLY_TOPIC_TEMPLATE.format(user_id=user_id, sn=device_sn)


def set_topic(user_id: str, device_sn: str) -> str:
    """Return the ``/thing/property/set`` topic (subscribed defensively).

    Unusual to subscribe to an outbound topic; we do it to match upstream
    (see ``createSubscribeTopics`` in ``ecoflow_utils.js`` lines 2556-2572).
    """
    return _SET_TOPIC_TEMPLATE.format(user_id=user_id, sn=device_sn)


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
    but only on topics we don't decode" vs "broker is acking but the
    device is idle cloud-side") instead of a bare timeout.
    """

    # Counts indexed by full topic string. We use a Counter rather than
    # a plain dict so the timeout-error renderer can call .most_common().
    topic_counts: Counter[str] = field(default_factory=Counter)

    # Did we successfully publish a latestQuotas request? Knowing this
    # tells the user whether "no telemetry" means "request never went
    # out" vs "request went out and was ignored".
    request_published: bool = False

    # Count of envelopes whose only decoded contents were cloud-ACK-shaped
    # UnroutableHeaders (see ``DecodedMessage.is_cloud_ack``). This is
    # the signal that the broker received our request and replied with
    # "got it, but the device is idle right now."
    cloud_ack_count: int = 0

    # Count of envelopes that contained unroutable (but non-ACK) headers
    # — e.g. cmd_func/cmd_id we haven't added to the routing table yet.
    # Surfaced in the timeout diagnostic so we know whether to investigate
    # new firmware messages.
    unroutable_header_count: int = 0

    # Count of headers carrying ``code == '-2'`` (the cloud-side
    # device-offline signal documented in upstream ``ecoflow_utils.js``
    # lines 318-322). Distinct from cloud_ack_count: a code=-2 envelope
    # is the broker affirmatively telling us the device is offline,
    # whereas a cloud-ack is the broker saying "I heard you" without
    # taking a position on device state. Surfacing this separately lets
    # the timeout diagnostic render "device offline (cloud reports
    # code=-2)" instead of a confusing generic UnroutableHeader dump.
    device_offline_count: int = 0

    # Number of successful latestQuotas re-publishes performed by the
    # poll-interval background task. ``request_published`` covers the
    # initial publish; this counter covers everything after.
    repolls_published: int = 0

    # Number of completed re-auth cycles (--reauth-interval). Visible to
    # callers so a long-running daemon can surface "we've rotated MQTT
    # credentials N times in the last hour" in a higher-level UI.
    reauth_cycles: int = 0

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
    poll_interval: float = 0.0,
    request_format: RequestFormat = "json",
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
    poll_interval:
        Seconds between background re-publishes of the ``latestQuotas``
        request. Set to ``0`` (the default) to disable. When > 0, a
        background asyncio task is spawned that publishes a fresh
        request every ``poll_interval`` seconds with a new ``seq``. Used
        by long-running ``--continuous`` collection to mirror upstream's
        5-minute poll cadence — without it, an idle device would never
        get re-prompted after the initial publish.
    request_format:
        Wire format for the ``latestQuotas`` request. ``"json"`` (the
        default) sends the UTF-8 JSON shape tolwi's ``DELTA_PRO_3``
        inherits from ``BaseInternalDevice.get_quota_message``
        (``custom_components/ecoflow_cloud/devices/__init__.py:203-211``);
        replies on ``get_reply`` arrive as JSON and are decoded by
        :func:`ecoflow_delta.json_request.decode_json_get_reply`.
        ``"protobuf"`` sends the legacy protobuf-encoded request the
        regular ``DELTA_3`` class uses (see
        ``custom_components/ecoflow_cloud/devices/internal/delta3.py:539-549``);
        replies are decoded by the existing protobuf pipeline. We default
        to JSON because the D361 (DELTA 3 Plus) is asymmetric — it
        inherits JSON, not protobuf, and our long-running ``code=-2``
        diagnostic strongly suggests that's the activation signal.

    Notes
    -----
    Caller is responsible for breaking out of the loop (via ``break``,
    ``asyncio.timeout``, etc.) — this function will otherwise run forever.

    On disconnect (network blip, broker reboot) the underlying
    ``aiomqtt.MqttError`` propagates out so the caller can decide whether
    to retry. Wrapping in a higher-level retry/backoff is left to the
    CLI / poller layer because the right behavior depends on whether the
    caller is one-shot or long-running.

    The decoder pipeline is "try JSON first, fall back to protobuf":
    every received MQTT payload is fed through
    :func:`decode_json_get_reply` (a fast JSON parse that fails cheaply
    on protobuf bytes), and only on parse failure do we hand the bytes
    to :func:`decode_envelope`. This keeps a single ``stream_telemetry``
    surface for both wire shapes — a D361 in JSON mode can still receive
    unsolicited protobuf push on ``/app/device/property/<SN>`` and have
    it surface normally.
    """
    user_id = credentials.user_id
    push_topic = property_topic(device_sn)
    reply_topic = get_reply_topic(user_id, device_sn)
    set_reply = set_reply_topic(user_id, device_sn)
    get_outbound = get_topic(user_id, device_sn)
    set_outbound = set_topic(user_id, device_sn)
    publish_topic = get_outbound  # we publish latestQuotas on the same /get path

    async with open_mqtt_client(credentials) as client:
        # Subscribe BEFORE publishing the request — otherwise the reply
        # can race past our subscription and disappear. Upstream subscribes
        # to all FIVE per-device topics; we mirror that exactly even though
        # ``/get`` and ``/set`` are outbound topics. Reasoning: the broker
        # may echo our own publish, another client (e.g. the mobile app)
        # on the same userId would publish there too, and the cost of an
        # extra SUBSCRIBE on an idle topic is essentially zero.
        await client.subscribe(push_topic)
        await client.subscribe(reply_topic)
        await client.subscribe(set_reply)
        await client.subscribe(get_outbound)
        await client.subscribe(set_outbound)
        logger.info(
            "subscribed to %s, %s, %s, %s, %s",
            push_topic,
            reply_topic,
            set_reply,
            get_outbound,
            set_outbound,
        )

        if debug_wildcard:
            wildcard = user_wildcard_topic(user_id)
            await client.subscribe(wildcard)
            logger.info("debug: also subscribed to wildcard %s", wildcard)

        if request_latest_quotas:
            request_payload = _build_request_payload(request_format)
            logger.info(
                "publishing latestQuotas (format=%s) request to %s (%d bytes, first 32 hex=%s)",
                request_format,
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

        # Optional: spawn a background task that re-publishes the
        # latestQuotas request every poll_interval seconds. Mirrors
        # upstream's 5-minute poll cadence so a long-running --continuous
        # session keeps prodding the cloud even if the device is idle.
        repolling_task: asyncio.Task[None] | None = None
        if poll_interval > 0 and request_latest_quotas:
            repolling_task = asyncio.create_task(
                _repolling_loop(
                    client,
                    publish_topic,
                    poll_interval,
                    stats,
                    request_format=request_format,
                ),
                name=f"ecoflow-repoll-{device_sn}",
            )

        try:
            async for message in client.messages:
                # Track every received message so a timeout-diagnostic
                # can report what (if anything) we DID see. This is
                # intentionally before the bytes-vs-other dispatch —
                # even non-binary frames tell the user the broker is
                # reachable.
                topic_str = str(message.topic)
                if stats is not None:
                    stats.topic_counts[topic_str] += 1

                # message.payload is `bytes | bytearray | str | int | float | None`
                # per aiomqtt. We only care about bytes — anything else
                # is a broker misconfiguration we shouldn't try to paper
                # over.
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

                payload_bytes = bytes(payload)

                # Option A — topic-based echo filter.
                #
                # EcoFlow's broker sometimes echoes our own outbound
                # ``latestQuotas`` JSON request back to us via the ``/get``
                # subscription (and may do the same on ``/set``). Per
                # EcoFlow's own convention, *replies* always arrive on
                # ``…/get_reply`` and ``…/set_reply``; anything that lands
                # on the bare ``/get`` or ``/set`` suffix is an outbound
                # request (ours or another client's on the same userId).
                #
                # We must NOT feed these echo payloads to decode_json_get_reply:
                # the decoder would see a JSON object with no ``data`` key,
                # compute ``data.online != 1 → True``, and emit a spurious
                # ``JsonOfflineMarker`` (false positive observed in field logs).
                #
                # Instead: skip the decode path entirely for echo topics.
                # In ``--debug`` mode the ``on_raw_message`` callback above
                # already logged the topic + byte-count, which is sufficient
                # to confirm the echo is happening. We additionally emit a
                # single DEBUG log line here with the first 32 bytes so an
                # operator with full DEBUG output can see the request content
                # without it cluttering normal output.
                if _is_echo_topic(topic_str):
                    logger.debug(
                        "skipping echo on %s (%d bytes, first 32 hex=%s) — "
                        "outbound request received back on subscribed /get or /set topic",
                        topic_str,
                        len(payload_bytes),
                        payload_bytes[:32].hex(),
                    )
                    continue

                # Step 1: try JSON decode. A successful parse means the
                # broker sent us a tolwi-shaped JSON reply (the D361
                # primary path). Failure means the bytes were protobuf or
                # something else; we fall through to the protobuf
                # decoder below. ``decode_json_get_reply`` returns None
                # (never raises) for any non-JSON input.
                json_reply = decode_json_get_reply(payload_bytes)
                if json_reply is not None:
                    for decoded in _json_reply_to_messages(json_reply, stats):
                        yield decoded
                    # Don't fall through to protobuf — a valid JSON
                    # payload is mutually exclusive with a valid
                    # protobuf payload at the wire level.
                    continue

                try:
                    # include_raw_payload_hex=True so the CLI can render
                    # hex in --debug. The cost is negligible (a single
                    # .hex() per unroutable header) and we don't want to
                    # re-decode just to get hex on demand.
                    for decoded in decode_envelope(payload_bytes, include_raw_payload_hex=True):
                        # Update stats BEFORE yielding so a caller that
                        # aborts mid-stream still has accurate counters.
                        # Note: device-offline (code=-2) is checked FIRST
                        # and is mutually exclusive with the other two
                        # buckets so the diagnostic can rely on
                        # device_offline_count being a clean count of
                        # affirmative cloud-side offline reports.
                        if stats is not None and decoded.type_name == "UnroutableHeader":
                            if decoded.is_device_offline():
                                stats.device_offline_count += 1
                            elif decoded.is_cloud_ack():
                                stats.cloud_ack_count += 1
                            else:
                                stats.unroutable_header_count += 1
                        yield decoded
                except ValueError as exc:
                    # decode_envelope only raises on envelope-level
                    # parse failure (per-inner failures are already
                    # swallowed at debug level). Log and continue so
                    # one bad message doesn't terminate the stream.
                    logger.warning("dropping malformed MQTT envelope: %s", exc)
        finally:
            # Cancel the repolling task on exit (success, error, or
            # caller break/aclose). Without this, an interrupted stream
            # leaves a dangling task that holds a reference to the now-
            # closed MQTT client and crashes on the next publish attempt.
            if repolling_task is not None:
                repolling_task.cancel()
                # Suppress both CancelledError (the expected exit) and
                # any other lingering exception from the publish loop —
                # we already logged transient publish errors inside the
                # loop itself, so re-raising here would just mask the
                # primary stream exit reason.
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await repolling_task


async def _repolling_loop(
    client: aiomqtt.Client,
    publish_topic: str,
    interval: float,
    stats: StreamStats | None,
    *,
    request_format: RequestFormat = "json",
) -> None:
    """Background task: publish a fresh latestQuotas every ``interval`` seconds.

    Sleeps ``interval`` first so the initial publish (already done by
    ``stream_telemetry``) and the first repoll don't fire back-to-back.
    Each repoll uses a fresh ``seq`` (derived from ``time.time()`` like
    upstream's ``Date.now()`` for the protobuf path, or a random tolwi-
    range int for the JSON path).

    The ``request_format`` argument selects the wire shape; it defaults
    to ``"json"`` to match the parent ``stream_telemetry`` default.

    Cancellation is the documented exit path — the caller cancels this
    task during stream teardown.
    """
    while True:
        try:
            await asyncio.sleep(interval)
        except asyncio.CancelledError:
            raise

        if request_format == "json":
            # JSON path: tolwi-range random seq inside the encoder. We
            # don't pin the seq here because the JSON encoder picks a
            # fresh one per call, matching the random-each-time behavior
            # of ``Message.gen_seq``.
            payload = _build_request_payload("json")
            seq_for_log: int | None = None
        else:
            # Protobuf path: hand the raw ms timestamp to the encoder;
            # it applies the signed int32 wrap internally (matching
            # upstream's protobufjs behavior).
            seq_raw = int(time.time() * 1000)
            payload = encode_latest_quotas_request(seq=seq_raw)
            seq_for_log = seq_raw & 0xFFFFFFFF
            if seq_for_log >= 0x80000000:
                seq_for_log -= 0x100000000

        try:
            await client.publish(publish_topic, payload, qos=_REQUEST_QOS)
        except aiomqtt.MqttError as exc:
            # Don't kill the background task on a transient publish
            # error — the next tick may succeed. The stream loop will
            # detect a hard disconnect via its own error path.
            logger.warning("repoll publish failed: %s", exc)
            continue

        if stats is not None:
            stats.repolls_published += 1
        if seq_for_log is None:
            logger.info(
                "repoll: published latestQuotas (format=%s, interval=%.1fs)",
                request_format,
                interval,
            )
        else:
            logger.info(
                "repoll: published latestQuotas (format=%s, seq=%d, interval=%.1fs)",
                request_format,
                seq_for_log,
                interval,
            )


# ---------------------------------------------------------------------------
# Helpers — payload construction and JSON-reply -> DecodedMessage conversion
# ---------------------------------------------------------------------------


def _is_echo_topic(topic: str) -> bool:
    """Return True if ``topic`` is an outbound (echo) topic, not a reply.

    EcoFlow's convention: replies arrive on ``…/get_reply`` and
    ``…/set_reply``; the bare ``…/get`` and ``…/set`` topics carry
    outbound requests (our own publishes echoed back, or commands from
    another client on the same userId). We filter these out of the decode
    pipeline so our own ``latestQuotas`` JSON request cannot be
    misinterpreted as a ``JsonOfflineMarker`` by the reply decoder.

    The check is a simple suffix match rather than a full-string
    comparison because the full topic strings are built at runtime from
    user_id / device_sn and are not known at compile time.
    """
    return any(topic.endswith(suffix) for suffix in _ECHO_TOPIC_SUFFIXES)


def _build_request_payload(request_format: RequestFormat) -> bytes:
    """Encode the ``latestQuotas`` request in the requested wire shape.

    Centralized so the initial publish and the repolling loop both go
    through the same dispatch and stay byte-compatible.
    """
    if request_format == "json":
        return encode_json_quota_request()
    # ``"protobuf"`` — keep the original path with a fresh time-based seq.
    return encode_latest_quotas_request()


# Synthetic ``type_name`` values for JSON-derived DecodedMessage emissions.
# Public-ish so CLI rendering branches can match them by string equality
# without importing constants from a sibling module's internals.
JSON_OFFLINE_TYPE_NAME = "JsonOfflineMarker"
JSON_QUOTA_TYPE_NAME = "JsonQuotaData"


def _json_reply_to_messages(
    reply: DecodedJsonReply,
    stats: StreamStats | None,
) -> list[DecodedMessage]:
    """Convert a :class:`DecodedJsonReply` into one or more DecodedMessages.

    We surface JSON replies through the same :class:`DecodedMessage`
    channel as the protobuf path so downstream consumers (the CLI's
    print/render logic, ``stream_telemetry``'s own counters) don't need
    to know two shapes. The two synthetic ``type_name`` values keep the
    JSON branch identifiable:

    * ``"JsonOfflineMarker"`` — the cloud reports the device offline
      (``data.online != 1`` per upstream rule). Counted in
      ``stats.device_offline_count`` so the timeout diagnostic can
      surface "device offline" identically to the protobuf code=-2
      path.
    * ``"JsonQuotaData"`` — a successful snapshot. ``fields`` holds the
      ``data`` dict (typically ``{"online": 1, "quotaMap": {...}}``,
      sometimes flat ``{"pd.soc": 87, ...}``). This is routable
      telemetry — yielding it satisfies the initial-timeout watchdog in
      the CLI.
    """
    if reply.is_offline:
        if stats is not None:
            stats.device_offline_count += 1
        # Carry just enough context for the diagnostic ("online" field
        # and operate_type echo). Keep ``cmd_func``/``cmd_id`` at their
        # default zeros — they're protobuf-only routing keys and have no
        # meaning here.
        return [
            DecodedMessage(
                cmd_func=0,
                cmd_id=0,
                type_name=JSON_OFFLINE_TYPE_NAME,
                fields={
                    "online": reply.online if reply.online is not None else 0,
                    "operate_type": reply.operate_type,
                },
            )
        ]

    # Online path: surface the whole data dict. ``data`` is guaranteed
    # non-None here because is_offline=False requires online == 1, which
    # requires data is not None.
    data = reply.data or {}
    return [
        DecodedMessage(
            cmd_func=0,
            cmd_id=0,
            type_name=JSON_QUOTA_TYPE_NAME,
            fields=dict(data),
        )
    ]
