"""Tests for the mqtt-status CLI debug-mode wiring and timeout diagnostic.

The CLI command itself isn't invoked end-to-end (that would require
either a live broker or a heavy MQTT mock harness); these tests target
the two pure helpers that determine its observable behavior:

* :func:`_configure_debug_logging` — must route ``mqtt`` (aiomqtt's
  default logger), ``ecoflow_delta``, and ``paho.mqtt.client`` to DEBUG
  level without duplicating handlers on repeated calls.
* :func:`_format_timeout_diagnostic` — must surface the StreamStats
  data (request_published flag, received-topic counts) so the user
  can tell "broker is silent" from "broker is chatty on topics we
  don't decode".
"""

from __future__ import annotations

import logging
from collections import Counter
from collections.abc import Iterator

import pytest

from ecoflow_delta.cli import _configure_debug_logging, _format_timeout_diagnostic
from ecoflow_delta.mqtt_client import StreamStats

# Loggers the debug-mode setup is supposed to touch. Kept in sync with
# the ``_DEBUG_LOGGER_NAMES`` private tuple in cli.py; the test will
# fail loudly if a future change drops one of these.
_EXPECTED_DEBUG_LOGGERS = ("ecoflow_delta", "mqtt", "paho.mqtt.client")


@pytest.fixture(autouse=True)
def _clean_debug_loggers() -> Iterator[None]:
    """Strip any ecoflow-mqtt-debug handlers between tests.

    Without this, the handlers attached by one test leak into the next
    and the idempotency assertion can't reliably observe "exactly one"
    handler. We restore the levels we touch so other tests that read
    logger state don't see surprise side effects either.
    """
    saved_levels: dict[str, int] = {}
    saved_propagate: dict[str, bool] = {}

    for name in _EXPECTED_DEBUG_LOGGERS:
        log = logging.getLogger(name)
        saved_levels[name] = log.level
        saved_propagate[name] = log.propagate
        log.handlers = [h for h in log.handlers if h.get_name() != "ecoflow-mqtt-debug"]

    yield

    for name in _EXPECTED_DEBUG_LOGGERS:
        log = logging.getLogger(name)
        log.handlers = [h for h in log.handlers if h.get_name() != "ecoflow-mqtt-debug"]
        log.setLevel(saved_levels[name])
        log.propagate = saved_propagate[name]


class TestConfigureDebugLogging:
    def test_sets_target_loggers_to_debug_level(self) -> None:
        # Sanity-check the precondition: none of the loggers are at
        # DEBUG by default. If a future Python or library change shifts
        # the defaults this assertion will need updating — but it pins
        # what we mean by "surfaces aiomqtt's logger" today.
        for name in _EXPECTED_DEBUG_LOGGERS:
            assert logging.getLogger(name).level != logging.DEBUG

        _configure_debug_logging()

        for name in _EXPECTED_DEBUG_LOGGERS:
            assert logging.getLogger(name).level == logging.DEBUG, f"{name} not set to DEBUG"

    def test_attaches_a_named_stream_handler(self) -> None:
        _configure_debug_logging()
        for name in _EXPECTED_DEBUG_LOGGERS:
            log = logging.getLogger(name)
            tagged = [h for h in log.handlers if h.get_name() == "ecoflow-mqtt-debug"]
            assert len(tagged) == 1, f"{name} should have exactly one debug handler"
            assert isinstance(tagged[0], logging.StreamHandler)

    def test_disables_propagation_to_root(self) -> None:
        # The whole point of attaching to specific names rather than the
        # root logger is so chatty third-party libraries (httpx, asyncio,
        # etc.) don't end up dumping to our stderr. Verify the bubble is
        # cut.
        _configure_debug_logging()
        for name in _EXPECTED_DEBUG_LOGGERS:
            assert logging.getLogger(name).propagate is False

    def test_is_idempotent(self) -> None:
        # Calling _configure_debug_logging multiple times must NOT pile
        # up handlers. If a future caller wires --debug from a long-lived
        # process (a daemon, a notebook kernel) the file-descriptor leak
        # this prevents matters.
        _configure_debug_logging()
        _configure_debug_logging()
        _configure_debug_logging()

        for name in _EXPECTED_DEBUG_LOGGERS:
            log = logging.getLogger(name)
            tagged = [h for h in log.handlers if h.get_name() == "ecoflow-mqtt-debug"]
            assert len(tagged) == 1, f"{name} accumulated {len(tagged)} handlers after 3 calls"


class TestFormatTimeoutDiagnostic:
    def test_reports_publish_failure_when_request_not_published(self) -> None:
        stats = StreamStats()  # request_published defaults to False
        msg = _format_timeout_diagnostic("ABC123", 30.0, stats)
        assert "NOT published" in msg
        # Still names the device so the user knows what the timeout was
        # actually waiting on.
        assert "ABC123" in msg
        assert "30s" in msg

    def test_reports_publish_success_and_zero_messages(self) -> None:
        stats = StreamStats(request_published=True)
        msg = _format_timeout_diagnostic("ABC123", 30.0, stats)

        # Affirmative confirmation that the request publish path worked.
        assert "published successfully" in msg
        # Specific zero-messages messaging — distinguishes "broker is
        # talking to us on weird topics" from "broker is silent".
        assert "ZERO" in msg
        # The offline-device hint is the actionable next step.
        assert "offline" in msg.lower()

    def test_reports_topic_counts_when_messages_arrived(self) -> None:
        # Simulate a connection that received messages but none decoded.
        # This is the most informative case for the user: it pinpoints
        # that the connection works and what topics ARE flowing.
        stats = StreamStats(request_published=True)
        stats.topic_counts = Counter(
            {
                "/app/9999/SN/thing/status": 5,
                "/app/9999/SN/thing/other": 2,
            }
        )
        msg = _format_timeout_diagnostic("SN", 10.0, stats)

        # Should not claim ZERO messages.
        assert "ZERO" not in msg
        # Should surface the total and per-topic breakdown so the user
        # knows where to look.
        assert "7 message" in msg  # 5 + 2
        assert "/app/9999/SN/thing/status=5" in msg
        assert "/app/9999/SN/thing/other=2" in msg
        # Should also nudge toward --debug for fuller logging.
        assert "--debug" in msg

    def test_caps_topic_summary_at_top_five(self) -> None:
        # Defensive: an EcoFlow broker quirk could in principle produce
        # many distinct topics. Make sure the diagnostic stays readable
        # — top 5 is plenty for a human to triage.
        stats = StreamStats(request_published=True)
        stats.topic_counts = Counter(
            {f"/topic/{i}": (10 - i) for i in range(10)}  # 10 unique topics
        )
        msg = _format_timeout_diagnostic("SN", 5.0, stats)

        # Topics 0..4 (highest counts) should appear; 5..9 should not.
        for i in range(5):
            assert f"/topic/{i}" in msg
        for i in range(5, 10):
            assert f"/topic/{i}" not in msg

    def test_reports_idle_cloud_side_when_only_acks_received(self) -> None:
        # The key new diagnostic path: we received messages, and ALL of
        # them decoded as cloud_ack envelopes (no routable telemetry,
        # no other unroutable headers). Surface the explicit
        # "IDLE cloud-side" message and the --reauth-interval hint.
        stats = StreamStats(request_published=True)
        stats.topic_counts = Counter({"/app/9999/SN/thing/property/get_reply": 3})
        stats.cloud_ack_count = 3
        # IMPORTANT: unroutable_header_count stays 0 — only acks were seen.
        msg = _format_timeout_diagnostic("P351ZAH4PGCJ0425", 30.0, stats)

        # Surfaces the specific failure mode.
        assert "IDLE cloud-side" in msg
        assert "P351ZAH4PGCJ0425" in msg
        # Quotes the count so the user knows we actually saw something.
        assert "3 ACK-only response" in msg
        # Mentions the ~15 minute TTL.
        assert "15 min" in msg
        # Suggests the next experiment.
        assert "--reauth-interval" in msg
        # Should NOT claim ZERO messages (we got 3).
        assert "ZERO" not in msg

    def test_mixed_acks_and_unroutables_uses_general_diagnostic(self) -> None:
        # If we received cloud_acks AND other unroutable headers, the
        # specific "IDLE cloud-side" path doesn't trigger — we fall
        # through to the general "broker delivered N message(s)" path
        # which mentions both counts so the user can still investigate.
        stats = StreamStats(request_published=True)
        stats.topic_counts = Counter({"/topic/a": 2, "/topic/b": 1})
        stats.cloud_ack_count = 1
        stats.unroutable_header_count = 2

        msg = _format_timeout_diagnostic("SN", 10.0, stats)

        # General path: mentions total messages and per-topic breakdown.
        assert "3 message" in msg
        # Calls out both subcounters so the human can decide which path
        # to dig into.
        assert "1 were cloud-ACK envelopes" in msg
        assert "2 were unroutable headers" in msg
        # The IDLE-cloud-side text is NOT used in this mixed case.
        assert "IDLE cloud-side" not in msg
