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
from typing import Any

import pytest

from ecoflow_delta.mqtt_auth import MqttCredentials
from ecoflow_delta.mqtt_client import (
    StreamStats,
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

        # Each publish used the configured interval and topic.
        for published_topic, payload, qos in client.published:
            assert published_topic == topic
            assert qos == 0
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
