"""Tests for the MQTT client module's topic helpers and stats dataclass.

The async ``stream_telemetry`` itself is intentionally not unit-tested
in this file — exercising it would require either a live EcoFlow broker
or a heavy aiomqtt mock that simulates the publish/subscribe loop. What
*is* tested here is the deterministic, pure-function surface:

* Topic templates produce the exact strings upstream uses.
* ``StreamStats`` behaves as expected (counter + flag + computed total).

The topic templates are critical because they encode upstream's URL
shape exactly. A typo here would cause the broker to silently accept
the subscription and then never deliver anything — exactly the failure
mode this iteration is trying to diagnose.
"""

from __future__ import annotations

from collections import Counter

from ecoflow_delta.mqtt_client import (
    StreamStats,
    get_reply_topic,
    get_topic,
    property_topic,
    set_reply_topic,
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
