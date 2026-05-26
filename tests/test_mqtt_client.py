"""Tests for the MQTT client module's topic helpers and stats dataclass.

The full async ``stream_telemetry`` is intentionally not exercised
end-to-end here — that would require a live EcoFlow broker or a heavy
aiomqtt mock that simulates the publish/subscribe loop. What *is*
tested here is the deterministic surface:

* Topic templates produce the exact strings upstream uses.
* ``StreamStats`` behaves as expected (counter + flag + computed total).
* The repolling background loop publishes at the right cadence given a
  mock client.

The topic templates are critical because they encode upstream's URL
shape exactly. A typo here would cause the broker to silently accept
the subscription and then never deliver anything — exactly the failure
mode this iteration is trying to diagnose.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from typing import Any, ClassVar

import pytest

from ecoflow_delta.mqtt_auth import MqttCredentials
from ecoflow_delta.mqtt_client import (
    JSON_OFFLINE_TYPE_NAME,
    JSON_QUOTA_TYPE_NAME,
    StreamStats,
    _is_echo_topic,
    _repolling_loop,
    get_reply_topic,
    get_topic,
    property_topic,
    set_reply_topic,
    set_topic,
    stream_telemetry,
    user_wildcard_topic,
)


class TestTopicHelpers:
    """The five topic builders, checked against the upstream URL shape.

    Upstream reference: ``createSubscribeTopics`` in
    foxthefox/ioBroker.ecoflow-mqtt/lib/ecoflow_utils.js, plus the
    ``/app/<mqttUserId>/<SN>/thing/property/get`` publish path in
    main.js around the ``item === 'latestQuotas'`` branch.
    """

    def test_property_topic_keeps_legacy_unsolicited_shape(self) -> None:
        # /app/device/property/<SN> — no userId in the path. This is the
        # original telemetry topic that was the *only* one v1 listened on.
        assert property_topic("SN1234") == "/app/device/property/SN1234"

    def test_get_topic_for_active_request_publish(self) -> None:
        assert get_topic("9999", "SN1234") == "/app/9999/SN1234/thing/property/get"

    def test_get_reply_topic_for_latestQuotas_response(self) -> None:
        # This is where the latestQuotas request reply lands. If the
        # template drifts, the response will be invisible to us and
        # the timeout will fire even though everything else worked.
        assert get_reply_topic("9999", "SN1234") == "/app/9999/SN1234/thing/property/get_reply"

    def test_set_reply_topic_is_distinct_from_get_reply(self) -> None:
        # We subscribe to set_reply defensively. The template must NOT
        # collide with get_reply or we'd be double-subscribing one topic
        # and missing the other.
        sr = set_reply_topic("9999", "SN1234")
        gr = get_reply_topic("9999", "SN1234")
        assert sr == "/app/9999/SN1234/thing/property/set_reply"
        assert sr != gr

    def test_set_topic_matches_upstream_shape(self) -> None:
        # ``/app/<userId>/<SN>/thing/property/set`` — outbound topic that
        # upstream subscribes to. Confirm we mirror the URL exactly so
        # the broker accepts the subscription with the same ACL.
        assert set_topic("9999", "SN1234") == "/app/9999/SN1234/thing/property/set"

    def test_user_wildcard_topic_is_user_scoped(self) -> None:
        # The --debug wildcard MUST be /app/<userId>/# — broader scopes
        # like '#' or '/app/#' would deliver other users' messages
        # (broker permitting) which is both noisy and a privacy hazard
        # in a multi-tenant broker.
        assert user_wildcard_topic("9999") == "/app/9999/#"

    def test_topics_handle_user_id_as_string(self) -> None:
        # ``user_id`` from the cert response is always a string in the
        # MqttCredentials dataclass (it's `str(user.userId)` upstream).
        # Confirm the templates don't accidentally coerce.
        topic = get_topic("1813990580612292609", "P351ZAH4PGCJ0425")
        assert "1813990580612292609" in topic
        assert "P351ZAH4PGCJ0425" in topic


class TestStreamStats:
    def test_defaults_to_zero_messages_and_publish_not_done(self) -> None:
        stats = StreamStats()
        assert stats.total_messages == 0
        assert stats.request_published is False
        # Counter behavior: missing key returns 0, never KeyError.
        assert stats.topic_counts["/never-seen"] == 0

    def test_total_messages_sums_counter(self) -> None:
        stats = StreamStats()
        stats.topic_counts["/a"] = 3
        stats.topic_counts["/b"] = 7
        assert stats.total_messages == 10

    def test_can_be_constructed_with_explicit_values(self) -> None:
        stats = StreamStats(
            topic_counts=Counter({"/x": 2}),
            request_published=True,
        )
        assert stats.total_messages == 2
        assert stats.request_published is True

    def test_new_counters_default_to_zero(self) -> None:
        # The four counters added in this iteration must all start at
        # zero so the timeout-diagnostic logic can rely on >0 meaning
        # "we actually observed this."
        stats = StreamStats()
        assert stats.cloud_ack_count == 0
        assert stats.unroutable_header_count == 0
        assert stats.repolls_published == 0
        assert stats.reauth_cycles == 0

    def test_device_offline_count_defaults_to_zero(self) -> None:
        # The new code=-2 counter must default to 0 so the diagnostic
        # path's "did we see any offline markers?" check is reliable.
        stats = StreamStats()
        assert stats.device_offline_count == 0


class TestStreamTelemetrySubscriptions:
    """Verify the full 5-topic subscription matches upstream.

    Upstream ``createSubscribeTopics`` in
    ``foxthefox/ioBroker.ecoflow-mqtt/lib/ecoflow_utils.js`` lines 2556-2572
    subscribes to all of:

    * /app/<userId>/<SN>/thing/property/set
    * /app/<userId>/<SN>/thing/property/set_reply
    * /app/<userId>/<SN>/thing/property/get
    * /app/<userId>/<SN>/thing/property/get_reply
    * /app/device/property/<SN>

    Our stream_telemetry must mirror that exactly. We don't open a real
    MQTT socket here — we monkeypatch ``open_mqtt_client`` to yield a
    fake client and inspect the captured ``.subscribe`` calls.
    """

    def test_all_five_per_device_topics_are_subscribed(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        subscribed: list[str] = []
        published: list[tuple[str, bytes, int]] = []

        class _FakeMessages:
            def __aiter__(self) -> Any:
                return self

            async def __anext__(self) -> Any:
                # Force the stream loop to exit after subscribe/publish
                # so the test doesn't hang.
                raise StopAsyncIteration

        class _FakeClient:
            messages = _FakeMessages()

            async def subscribe(self, topic: str) -> None:
                subscribed.append(topic)

            async def publish(self, topic: str, payload: bytes, qos: int = 0) -> None:
                published.append((topic, bytes(payload), qos))

        class _FakeCtx:
            async def __aenter__(self) -> _FakeClient:
                return _FakeClient()

            async def __aexit__(self, *args: Any) -> None:
                pass

        def fake_open_mqtt_client(credentials: MqttCredentials) -> _FakeCtx:
            return _FakeCtx()

        monkeypatch.setattr("ecoflow_delta.mqtt_client.open_mqtt_client", fake_open_mqtt_client)

        creds = MqttCredentials(
            host="x",
            port=1,
            protocol="mqtts",
            username="u",
            password="p",
            user_id="9999",
        )

        async def runner() -> None:
            stream = stream_telemetry(creds, "SN1234")
            async for _ in stream:  # pragma: no cover — fake yields nothing
                break

        asyncio.run(runner())

        # The five per-device topics, in subscribe order. The order
        # matters less than the SET being correct, but we pin it so a
        # future refactor that accidentally drops one fails loudly.
        expected = {
            "/app/device/property/SN1234",
            "/app/9999/SN1234/thing/property/get_reply",
            "/app/9999/SN1234/thing/property/set_reply",
            "/app/9999/SN1234/thing/property/get",
            "/app/9999/SN1234/thing/property/set",
        }
        assert set(subscribed) == expected
        # And the publish path is still wired up to the /get topic.
        assert any(t == "/app/9999/SN1234/thing/property/get" for t, _, _ in published)


class TestStreamTelemetryJsonBranch:
    """Cover the JSON request_format end-to-end through the message loop.

    These tests use the same fake-aiomqtt scaffolding as
    ``TestStreamTelemetrySubscriptions`` but with a pre-seeded JSON
    reply on the message queue so we can prove:

    * ``request_format='json'`` publishes JSON bytes (not protobuf).
    * QoS 1 is used (tolwi alignment).
    * A JSON ``online=1`` reply surfaces as a ``JsonQuotaData``
      DecodedMessage that the caller would treat as routable telemetry.
    * A JSON ``online=0`` reply increments ``stats.device_offline_count``
      and surfaces as ``JsonOfflineMarker``.
    """

    def _build_runner(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        reply_payload: bytes,
        request_format: str,
    ) -> tuple[list[Any], list[tuple[str, bytes, int]], StreamStats]:
        """Run stream_telemetry with one canned reply on the wire.

        Returns (decoded_messages, published, stats).
        """
        published: list[tuple[str, bytes, int]] = []
        decoded_out: list[Any] = []

        class _Msg:
            topic = "/app/9999/SN1234/thing/property/get_reply"
            payload = reply_payload

        class _FakeMessages:
            _emitted = False

            def __aiter__(self) -> Any:
                return self

            async def __anext__(self) -> Any:
                # Yield exactly one canned reply, then stop the loop.
                if not self._emitted:
                    self._emitted = True
                    return _Msg()
                raise StopAsyncIteration

        class _FakeClient:
            messages = _FakeMessages()

            async def subscribe(self, topic: str) -> None:
                pass

            async def publish(self, topic: str, payload: bytes, qos: int = 0) -> None:
                published.append((topic, bytes(payload), qos))

        class _FakeCtx:
            async def __aenter__(self) -> _FakeClient:
                return _FakeClient()

            async def __aexit__(self, *args: Any) -> None:
                pass

        def fake_open(credentials: MqttCredentials) -> _FakeCtx:
            return _FakeCtx()

        monkeypatch.setattr("ecoflow_delta.mqtt_client.open_mqtt_client", fake_open)

        creds = MqttCredentials(
            host="x",
            port=1,
            protocol="mqtts",
            username="u",
            password="p",
            user_id="9999",
        )
        stats = StreamStats()

        async def runner() -> None:
            stream = stream_telemetry(
                creds,
                "SN1234",
                stats=stats,
                request_format=request_format,  # type: ignore[arg-type]
            )
            async for d in stream:
                decoded_out.append(d)

        asyncio.run(runner())
        return decoded_out, published, stats

    def test_json_format_publishes_json_bytes_at_qos_1(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # A canned online reply just so the loop has something to
        # consume; the assertion focus is on the OUTGOING publish.
        reply = b'{"data":{"online":1,"quotaMap":{"pd.soc":50}},"operateType":"latestQuotas"}'
        _decoded, published, _stats = self._build_runner(
            monkeypatch, reply_payload=reply, request_format="json"
        )
        # Exactly one publish (the initial latestQuotas request).
        assert len(published) == 1
        topic, payload, qos = published[0]
        # Publishes to the /get topic per the upstream URL shape.
        assert topic == "/app/9999/SN1234/thing/property/get"
        # QoS 1 — tolwi alignment.
        assert qos == 1
        # Bytes are valid JSON with the tolwi-shape keys.
        import json as _json

        parsed = _json.loads(payload)
        assert parsed["operateType"] == "latestQuotas"
        assert parsed["from"] == "HomeAssistant"
        assert parsed["version"] == "1.1"
        assert isinstance(parsed["id"], str)

    def test_protobuf_format_still_publishes_protobuf_bytes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # When the user explicitly picks --request-format protobuf, the
        # legacy protobuf encoder must still be invoked. Verify by
        # asserting the published payload is NOT JSON.
        reply = b'{"data":{"online":1,"quotaMap":{"pd.soc":50}},"operateType":"latestQuotas"}'
        _decoded, published, _stats = self._build_runner(
            monkeypatch, reply_payload=reply, request_format="protobuf"
        )
        assert len(published) == 1
        _topic, payload, qos = published[0]
        assert qos == 1
        # Protobuf bytes don't parse as JSON. Catch both
        # JSONDecodeError (well-formed UTF-8 but wrong shape) AND
        # UnicodeDecodeError (raw protobuf often contains bytes that
        # aren't valid UTF-8 at all).
        import json as _json

        try:
            _json.loads(payload)
            json_parseable = True
        except (_json.JSONDecodeError, UnicodeDecodeError):
            json_parseable = False
        assert not json_parseable, "protobuf payload should not be valid JSON"

    def test_online_json_reply_surfaces_as_routable_telemetry(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # online=1 reply: must arrive as JsonQuotaData with the data
        # dict surfaced. This is what clears the initial-timeout
        # watchdog in the CLI.
        reply = (
            b'{"data":{"online":1,"quotaMap":{"pd.soc":87,"pd.outWatts":150}},'
            b'"operateType":"latestQuotas","id":"99","version":"1.1"}'
        )
        decoded, _published, stats = self._build_runner(
            monkeypatch, reply_payload=reply, request_format="json"
        )
        assert len(decoded) == 1
        msg = decoded[0]
        assert msg.type_name == JSON_QUOTA_TYPE_NAME
        # The data dict must be surfaced verbatim.
        assert msg.fields["online"] == 1
        assert msg.fields["quotaMap"]["pd.soc"] == 87
        # An online reply does NOT increment device_offline_count.
        assert stats.device_offline_count == 0

    def test_offline_json_reply_increments_device_offline_count(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # online=0 reply: must arrive as JsonOfflineMarker AND bump
        # stats.device_offline_count so the timeout diagnostic can
        # report "device offline" identically to the protobuf code=-2
        # path.
        reply = b'{"data":{"online":0},"operateType":"latestQuotas","id":"55","version":"1.1"}'
        decoded, _published, stats = self._build_runner(
            monkeypatch, reply_payload=reply, request_format="json"
        )
        assert len(decoded) == 1
        msg = decoded[0]
        assert msg.type_name == JSON_OFFLINE_TYPE_NAME
        assert stats.device_offline_count == 1


class _FakeMqttClient:
    """Minimal stand-in for aiomqtt.Client that records publish calls.

    We only need ``.publish(topic, payload, qos=...)`` to be awaitable
    and to capture its arguments. Constructing a real aiomqtt.Client
    here would require network sockets and TLS context the test loop
    doesn't have.
    """

    def __init__(self) -> None:
        self.published: list[tuple[str, bytes, int]] = []

    async def publish(self, topic: str, payload: bytes, qos: int = 0) -> None:
        self.published.append((topic, bytes(payload), qos))


class TestRepollingLoop:
    """The background republisher must publish once per ``interval``.

    We can't realistically wait 5 minutes in a unit test, so we patch
    ``asyncio.sleep`` to be a no-op-ish counter. The loop's structure
    is: sleep -> publish -> sleep -> publish ... so N publishes implies
    N sleeps were awaited.

    These tests don't use pytest-asyncio (not a project dep) — they
    drive each coroutine through ``asyncio.run`` directly.
    """

    def test_publishes_once_per_interval(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # Replace asyncio.sleep with a counter that cancels the loop
        # after exactly 3 ticks. This proves the loop calls publish
        # once per sleep cycle without us waiting wall-clock seconds.
        sleep_calls: list[float] = []

        async def fake_sleep(seconds: float) -> None:
            sleep_calls.append(seconds)
            if len(sleep_calls) >= 3:
                raise asyncio.CancelledError

        monkeypatch.setattr("ecoflow_delta.mqtt_client.asyncio.sleep", fake_sleep)

        client = _FakeMqttClient()
        stats = StreamStats()
        topic = "/app/9999/SN1234/thing/property/get"

        async def runner() -> None:
            with pytest.raises(asyncio.CancelledError):
                await _repolling_loop(client, topic, interval=300.0, stats=stats)  # type: ignore[arg-type]

        asyncio.run(runner())

        # Three sleep calls, three publishes? No — the loop publishes
        # AFTER sleep, so the 3rd sleep raises before the 3rd publish.
        # We expect exactly 2 publishes (after sleeps 1 and 2).
        assert len(client.published) == 2
        assert stats.repolls_published == 2

        # Each publish used the configured interval and topic. QoS pinned
        # to 1 to mirror tolwi (api/ecoflow_mqtt.py:119); a regression
        # to 0 would lose the broker-side PUBACK signal we now rely on.
        for published_topic, payload, qos in client.published:
            assert published_topic == topic
            assert qos == 1
            # Payload is the latestQuotas wire bytes — non-empty.
            assert len(payload) > 0

        # All three sleeps were for the configured interval.
        assert sleep_calls == [300.0, 300.0, 300.0]

    def test_swallows_transient_publish_errors(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # If publish raises (broker hiccup), the loop must continue —
        # the next tick may succeed and we don't want a transient blip
        # to kill the long-running poller.
        import aiomqtt

        sleep_calls: list[float] = []

        async def fake_sleep(seconds: float) -> None:
            sleep_calls.append(seconds)
            if len(sleep_calls) >= 3:
                raise asyncio.CancelledError

        monkeypatch.setattr("ecoflow_delta.mqtt_client.asyncio.sleep", fake_sleep)

        class FlakyClient:
            def __init__(self) -> None:
                self.attempts = 0

            async def publish(self, topic: str, payload: bytes, qos: int = 0) -> None:
                self.attempts += 1
                if self.attempts == 1:
                    raise aiomqtt.MqttError("transient broker error")

        client: Any = FlakyClient()
        stats = StreamStats()

        async def runner() -> None:
            with pytest.raises(asyncio.CancelledError):
                await _repolling_loop(client, "/topic", interval=1.0, stats=stats)

        asyncio.run(runner())

        # Two publish attempts (failure + success). Only the successful
        # one increments the counter.
        assert client.attempts == 2
        assert stats.repolls_published == 1


class TestReauthBackoff:
    """The CLI's _authenticate_with_backoff must:

    * Retry on EcoFlowError, capped at 60s between attempts.
    * Succeed when the underlying auth call eventually succeeds.
    * Use exponential growth (1s -> 2s -> 4s -> 8s ...) for backoff.

    We patch ``get_mqtt_credentials`` and ``asyncio.sleep`` to observe
    the retry sequence without waiting wall-clock seconds.
    """

    def test_succeeds_after_transient_failures(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from ecoflow_delta import cli as cli_module
        from ecoflow_delta.errors import EcoFlowAPIError

        # Track sleeps so we can confirm exponential backoff cadence.
        sleep_calls: list[float] = []

        async def fake_sleep(seconds: float) -> None:
            sleep_calls.append(seconds)

        attempts: list[int] = [0]

        async def flaky_auth(email: str, password: str) -> Any:
            attempts[0] += 1
            if attempts[0] <= 2:
                raise EcoFlowAPIError(f"transient #{attempts[0]}")
            # On the third try, "succeed" by returning a sentinel that
            # _authenticate_with_backoff just returns through.
            return object()

        # cli.py calls ``await asyncio.sleep(delay)`` against the real
        # asyncio module — patch the attribute directly. Tests reset it
        # automatically thanks to monkeypatch.
        monkeypatch.setattr("asyncio.sleep", fake_sleep)
        monkeypatch.setattr(cli_module, "get_mqtt_credentials", flaky_auth)

        result = asyncio.run(cli_module._authenticate_with_backoff("user@example.com", "password"))

        # Authenticator returned the sentinel.
        assert result is not None
        # Three attempts total: two failures + one success.
        assert attempts[0] == 3
        # Two backoffs between failures: 1.0s and 2.0s (exponential).
        assert sleep_calls == [1.0, 2.0]

    def test_backoff_caps_at_60_seconds(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # If the auth function keeps failing, the sleep delay must not
        # exceed 60s. Verify by letting it fail many times and checking
        # the recorded delays.
        from ecoflow_delta import cli as cli_module
        from ecoflow_delta.errors import EcoFlowAPIError

        sleep_calls: list[float] = []

        class _Flaky:
            should_succeed = False

            async def __call__(self, email: str, password: str) -> Any:
                if self.should_succeed:
                    return object()
                raise EcoFlowAPIError("persistent failure")

        flaky = _Flaky()

        async def fake_sleep(seconds: float) -> None:
            sleep_calls.append(seconds)
            # Stop after 10 backoffs so the test terminates.
            if len(sleep_calls) >= 10:
                flaky.should_succeed = True

        monkeypatch.setattr("asyncio.sleep", fake_sleep)
        monkeypatch.setattr(cli_module, "get_mqtt_credentials", flaky)

        asyncio.run(cli_module._authenticate_with_backoff("user@example.com", "password"))

        # Backoff sequence: 1, 2, 4, 8, 16, 32, 60, 60, 60, 60.
        # The 7th backoff would naturally be 64s but is capped to 60s.
        assert sleep_calls == [1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 60.0, 60.0, 60.0, 60.0]


class TestIsEchoTopic:
    """Unit tests for the _is_echo_topic helper (Option A filter).

    The echo filter is the primary defence against a false-positive
    JsonOfflineMarker caused by the broker looping our own outbound
    latestQuotas request back to us on the /get subscription. These
    tests pin the exact set of topic suffixes that must be filtered and
    confirm that reply topics (get_reply, set_reply) and the push topic
    (device/property/<SN>) pass through.
    """

    # Topics that carry outbound requests and MUST be treated as echoes.
    _ECHO_TOPICS: ClassVar[list[str]] = [
        "/app/9999/SN1234/thing/property/get",
        "/app/1813990580612292609/P351ZAH4PGCJ0425/thing/property/get",
        "/app/9999/SN1234/thing/property/set",
        "/app/1813990580612292609/P351ZAH4PGCJ0425/thing/property/set",
    ]

    # Topics that carry replies and MUST NOT be treated as echoes.
    _REPLY_TOPICS: ClassVar[list[str]] = [
        "/app/9999/SN1234/thing/property/get_reply",
        "/app/9999/SN1234/thing/property/set_reply",
        "/app/device/property/SN1234",
        "/app/9999/#",
    ]

    def test_get_topic_is_echo(self) -> None:
        assert _is_echo_topic("/app/9999/SN1234/thing/property/get") is True

    def test_set_topic_is_echo(self) -> None:
        assert _is_echo_topic("/app/9999/SN1234/thing/property/set") is True

    def test_get_reply_is_not_echo(self) -> None:
        assert _is_echo_topic("/app/9999/SN1234/thing/property/get_reply") is False

    def test_set_reply_is_not_echo(self) -> None:
        assert _is_echo_topic("/app/9999/SN1234/thing/property/set_reply") is False

    def test_push_topic_is_not_echo(self) -> None:
        assert _is_echo_topic("/app/device/property/SN1234") is False

    def test_wildcard_topic_is_not_echo(self) -> None:
        assert _is_echo_topic("/app/9999/#") is False

    def test_all_echo_topics_classified_correctly(self) -> None:
        for topic in self._ECHO_TOPICS:
            assert _is_echo_topic(topic) is True, f"expected echo: {topic}"

    def test_all_reply_topics_pass_through(self) -> None:
        for topic in self._REPLY_TOPICS:
            assert _is_echo_topic(topic) is False, f"expected pass-through: {topic}"


class TestStreamTelemetryEchoFilter:
    """Verify that messages arriving on /get and /set topics are silently
    skipped by stream_telemetry — they do NOT yield any DecodedMessage and
    do NOT increment device_offline_count.

    This is the regression guard for the false-positive JsonOfflineMarker
    described in the bug report: the broker echoes our outbound
    latestQuotas JSON request back to us on the /get subscription; without
    the echo filter, decode_json_get_reply would parse the request, find
    no 'data' key, and (mis)classify it as an offline device.
    """

    def _build_runner(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        topic: str,
        payload: bytes,
        debug: bool = False,
    ) -> tuple[list[Any], StreamStats, list[str]]:
        """Deliver one message on ``topic`` through stream_telemetry.

        Returns (decoded_messages, stats, debug_log_lines).
        """
        decoded_out: list[Any] = []
        debug_lines: list[str] = []

        class _Msg:
            pass

        msg = _Msg()
        msg.topic = topic  # type: ignore[attr-defined]
        msg.payload = payload  # type: ignore[attr-defined]

        class _FakeMessages:
            _emitted = False

            def __aiter__(self) -> Any:
                return self

            async def __anext__(self) -> Any:
                if not self._emitted:
                    self._emitted = True
                    return msg
                raise StopAsyncIteration

        class _FakeClient:
            messages = _FakeMessages()

            async def subscribe(self, topic: str) -> None:
                pass

            async def publish(self, topic: str, payload: bytes, qos: int = 0) -> None:
                pass

        class _FakeCtx:
            async def __aenter__(self) -> _FakeClient:
                return _FakeClient()

            async def __aexit__(self, *args: Any) -> None:
                pass

        def fake_open(credentials: MqttCredentials) -> _FakeCtx:
            return _FakeCtx()

        monkeypatch.setattr("ecoflow_delta.mqtt_client.open_mqtt_client", fake_open)

        import logging

        class _Capture(logging.Handler):
            def emit(self, record: logging.LogRecord) -> None:
                debug_lines.append(record.getMessage())

        capture = _Capture()
        capture.setLevel(logging.DEBUG)
        import logging as _logging

        mqtt_logger = _logging.getLogger("ecoflow_delta.mqtt_client")
        old_level = mqtt_logger.level
        mqtt_logger.setLevel(logging.DEBUG)
        mqtt_logger.addHandler(capture)

        creds = MqttCredentials(
            host="x",
            port=1,
            protocol="mqtts",
            username="u",
            password="p",
            user_id="9999",
        )
        stats = StreamStats()

        async def runner() -> None:
            stream = stream_telemetry(
                creds,
                "SN1234",
                stats=stats,
                request_format="json",
            )
            async for d in stream:
                decoded_out.append(d)

        asyncio.run(runner())

        # Clean up logger
        mqtt_logger.removeHandler(capture)
        mqtt_logger.setLevel(old_level)

        return decoded_out, stats, debug_lines

    def test_echo_on_get_topic_yields_no_message(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # A 113-byte JSON latestQuotas request echoed back on /get must
        # produce ZERO decoded messages (no JsonOfflineMarker, no anything).
        import json as _json

        echo_payload = _json.dumps(
            {
                "from": "HomeAssistant",
                "id": "999912345",
                "version": "1.1",
                "moduleType": 0,
                "operateType": "latestQuotas",
                "params": {},
            },
            separators=(",", ":"),
        ).encode("utf-8")

        decoded, _stats, _debug = self._build_runner(
            monkeypatch,
            topic="/app/9999/SN1234/thing/property/get",
            payload=echo_payload,
        )
        assert decoded == [], "echo on /get must not yield any decoded message"

    def test_echo_on_get_topic_does_not_increment_device_offline_count(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # The false-positive: without the echo filter, device_offline_count
        # would be 1. With it, the message is dropped before decoding.
        import json as _json

        echo_payload = _json.dumps(
            {
                "from": "HomeAssistant",
                "id": "999954321",
                "version": "1.1",
                "moduleType": 0,
                "operateType": "latestQuotas",
                "params": {},
            },
            separators=(",", ":"),
        ).encode("utf-8")

        _decoded, stats, _debug = self._build_runner(
            monkeypatch,
            topic="/app/9999/SN1234/thing/property/get",
            payload=echo_payload,
        )
        assert stats.device_offline_count == 0, (
            "echo on /get must NOT increment device_offline_count; "
            "a false-positive would mis-report the device as offline"
        )

    def test_echo_on_get_topic_is_visible_in_debug_log(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # In --debug mode (log level DEBUG), the skipped echo must still
        # be surfaced as a DEBUG log line so operators can confirm the
        # echo is happening without it affecting stats or rendering.
        import json as _json

        echo_payload = _json.dumps(
            {"from": "HomeAssistant", "id": "999900001", "operateType": "latestQuotas"},
            separators=(",", ":"),
        ).encode("utf-8")

        _decoded, _stats, debug_lines = self._build_runner(
            monkeypatch,
            topic="/app/9999/SN1234/thing/property/get",
            payload=echo_payload,
        )
        # At least one DEBUG line must mention "echo" or "skipping echo"
        # so an operator piping --debug can spot the loopback.
        echo_lines = [line for line in debug_lines if "echo" in line.lower()]
        assert echo_lines, (
            "expected a DEBUG log line containing 'echo' when a message arrives "
            "on a /get topic; got debug lines: " + str(debug_lines)
        )

    def test_echo_on_set_topic_also_skipped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # The same filter applies to /set — commands from another client
        # or our own future set-command echoes should not be decoded as
        # replies.
        set_echo_payload = b'{"operateType":"someCommand","params":{}}'

        decoded, stats, _debug = self._build_runner(
            monkeypatch,
            topic="/app/9999/SN1234/thing/property/set",
            payload=set_echo_payload,
        )
        assert decoded == [], "echo on /set must not yield any decoded message"
        assert stats.device_offline_count == 0

    def test_get_reply_still_decoded_normally(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # Confirming the inverse: a valid online JSON reply arriving on
        # /get_REPLY must still be decoded and yield JsonQuotaData.
        reply_payload = (
            b'{"data":{"online":1,"quotaMap":{"pd.soc":75}},'
            b'"operateType":"latestQuotas","id":"99","version":"1.1"}'
        )
        decoded, stats, _debug = self._build_runner(
            monkeypatch,
            topic="/app/9999/SN1234/thing/property/get_reply",
            payload=reply_payload,
        )
        assert len(decoded) == 1
        assert decoded[0].type_name == JSON_QUOTA_TYPE_NAME
        assert stats.device_offline_count == 0
