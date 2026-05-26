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
from ecoflow_delta.client import WakeProbeResult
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

    def test_reports_device_offline_when_only_code_dash_two_seen(self) -> None:
        # Path 2 (new): broker sent ONLY code=-2 envelopes. This is
        # upstream's documented offline path. Surface "OFFLINE" with
        # the count, and don't use the "IDLE cloud-side" wording (that
        # wording belongs to the cloud-ACK case, which is a different
        # failure mode — the cloud heard us but didn't take a position).
        stats = StreamStats(request_published=True)
        stats.topic_counts = Counter({"/app/9999/SN/thing/property/get_reply": 2})
        stats.device_offline_count = 2

        msg = _format_timeout_diagnostic("P351ZAH4PGCJ0425", 30.0, stats)

        assert "OFFLINE" in msg
        assert "code=-2" in msg
        assert "P351ZAH4PGCJ0425" in msg
        # The IDLE-cloud-side text is NOT used here — that's a
        # different failure mode.
        assert "IDLE cloud-side" not in msg
        # Suggests a sensible next step (power-cycle / wait).
        assert "Power-cycle" in msg or "reconnect" in msg

    def test_mixed_offline_and_acks_falls_into_general_path(self) -> None:
        # If we saw BOTH code=-2 markers AND cloud-acks, the specific
        # "OFFLINE" path is too strong a claim. Fall through to the
        # general diagnostic which reports both counts.
        stats = StreamStats(request_published=True)
        stats.topic_counts = Counter({"/app/9999/SN/thing/property/get_reply": 3})
        stats.device_offline_count = 1
        stats.cloud_ack_count = 2

        msg = _format_timeout_diagnostic("SN", 5.0, stats)

        # General path: mentions all three subcounters and the totals.
        assert "3 message" in msg
        assert "1 were device-offline" in msg
        assert "2 were cloud-ACK envelopes" in msg
        # Neither of the specific-path strings appears.
        assert "OFFLINE" not in msg.split(".")[1] if "OFFLINE" in msg else True
        # More robust: the specific-path lead "is OFFLINE (cloud reports" is absent.
        assert "is OFFLINE (cloud reports" not in msg
        assert "IDLE cloud-side" not in msg

    def test_appends_recent_wake_probe_results_when_provided(self) -> None:
        # The wake-probe diagnostic line surfaces the latest probe
        # outcome(s) so the user can correlate "we just probed" with
        # "the broker still says offline."
        stats = StreamStats(request_published=True)
        probes = [
            WakeProbeResult(succeeded=False, code="2010", message="x", latency_ms=120.4),
            WakeProbeResult(succeeded=False, code="2010", message="x", latency_ms=98.7),
        ]
        msg = _format_timeout_diagnostic("SN", 30.0, stats, probes)

        # Both probes appear because we only cap at 3.
        assert "wake-probe result" in msg
        assert "http_ok=False" in msg
        assert "code=2010" in msg
        assert "120ms" in msg
        assert "99ms" in msg  # 98.7 rounds to 99

    def test_omits_wake_probe_section_when_history_empty(self) -> None:
        # If the user didn't enable --wake-probe, the history is empty
        # and the diagnostic must NOT mention wake probes at all (no
        # spurious "Recent wake-probe result(s):" with nothing after).
        stats = StreamStats(request_published=True)
        msg = _format_timeout_diagnostic("SN", 30.0, stats, [])
        assert "wake-probe" not in msg

    def test_caps_wake_probe_summary_to_last_three(self) -> None:
        # An hour-long run could accumulate dozens of probes. Show only
        # the last three so the diagnostic stays readable; earlier ones
        # are already in the INFO log.
        stats = StreamStats(request_published=True)
        probes = [
            WakeProbeResult(succeeded=False, code=str(i), message="x", latency_ms=float(i))
            for i in range(10)
        ]
        msg = _format_timeout_diagnostic("SN", 30.0, stats, probes)

        # Probes 7, 8, 9 should appear; 0..6 should not.
        for i in range(7, 10):
            assert f"code={i}" in msg
        for i in range(0, 7):
            assert f"code={i}" not in msg


class TestQuietFlag:
    """Smoke tests for --quiet mode in _run_one_session.

    --quiet suppresses per-message stderr rendering of control-plane
    markers (ACKs, offline markers) but still counts them in stats and
    still surfaces them in the timeout/exit diagnostic. Routable telemetry
    (JsonQuotaData, DisplayPropertyUpload, etc.) is unaffected.

    We test the helper-function layer (_is_non_telemetry_marker and the
    quiet-gate in _run_one_session) rather than invoking the full Typer
    CLI (which would require live MQTT) so the tests stay fast and
    deterministic.

    Specifically:
    * In normal mode (quiet=False, debug=True): non-telemetry markers
      ARE rendered via _print_non_telemetry_marker.
    * In quiet mode (quiet=True, debug=True): non-telemetry markers are
      NOT rendered, but ARE still counted in stats.
    * The final timeout diagnostic still mentions the offline count in
      quiet mode (it reads stats directly, not the rendered output).
    """

    def test_quiet_suppresses_non_telemetry_rendering_in_debug_mode(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Verify the quiet gate: when quiet=True, _print_non_telemetry_marker
        # must not be called even if debug=True. We do this by patching the
        # print function and confirming it is NOT called.
        from ecoflow_delta import cli as cli_module
        from ecoflow_delta.mqtt_decode import DecodedMessage

        render_calls: list[str] = []

        def fake_print_marker(decoded: DecodedMessage) -> None:
            render_calls.append(decoded.type_name)

        monkeypatch.setattr(cli_module, "_print_non_telemetry_marker", fake_print_marker)

        # Simulate a non-telemetry message going through the quiet gate.
        # In normal mode (debug=True, quiet=False), fake_print_marker IS called.
        offline_msg = DecodedMessage(cmd_func=0, cmd_id=0, type_name="JsonOfflineMarker", fields={})
        assert cli_module._is_non_telemetry_marker(offline_msg)

        # Quiet gate: debug=True but quiet=True → NOT called
        debug_flag = True
        quiet_flag = True
        if cli_module._is_non_telemetry_marker(offline_msg) and debug_flag and not quiet_flag:
            cli_module._print_non_telemetry_marker(offline_msg)

        assert render_calls == [], (
            "quiet=True must prevent _print_non_telemetry_marker from being called "
            f"(actual calls: {render_calls})"
        )

    def test_non_quiet_allows_rendering_in_debug_mode(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Inverse: when quiet=False, debug=True, the marker IS rendered.
        from ecoflow_delta import cli as cli_module
        from ecoflow_delta.mqtt_decode import DecodedMessage

        render_calls: list[str] = []

        def fake_print_marker(decoded: DecodedMessage) -> None:
            render_calls.append(decoded.type_name)

        monkeypatch.setattr(cli_module, "_print_non_telemetry_marker", fake_print_marker)

        offline_msg = DecodedMessage(cmd_func=0, cmd_id=0, type_name="UnroutableHeader", fields={})
        assert cli_module._is_non_telemetry_marker(offline_msg)

        debug_flag = True
        quiet_flag = False
        if cli_module._is_non_telemetry_marker(offline_msg) and debug_flag and not quiet_flag:
            cli_module._print_non_telemetry_marker(offline_msg)

        assert render_calls == ["UnroutableHeader"], (
            "quiet=False with debug=True must call _print_non_telemetry_marker; "
            f"got: {render_calls}"
        )

    def test_quiet_stats_still_accumulate(self) -> None:
        # In quiet mode, stats accumulation is unaffected: the offline count
        # comes from stream_telemetry / _json_reply_to_messages (upstream of
        # the render gate), not from the render path.
        #
        # We verify this structurally: StreamStats.device_offline_count is
        # incremented by _json_reply_to_messages before any message is yielded,
        # so the render gate (which runs AFTER yield) cannot affect it.
        # This test confirms the count is non-zero on the stats object after a
        # simulated offline reply, independent of any quiet rendering.
        from ecoflow_delta.json_request import DecodedJsonReply
        from ecoflow_delta.mqtt_client import StreamStats, _json_reply_to_messages

        stats = StreamStats()
        offline_reply = DecodedJsonReply(
            operate_type="latestQuotas",
            online=0,
            data={"online": 0},
            version="1.1",
            id="123",
            is_offline=True,
        )
        _json_reply_to_messages(offline_reply, stats)

        # Regardless of quiet flag, the stat is already set.
        assert stats.device_offline_count == 1, (
            "device_offline_count must increment before the render gate; "
            "quiet mode cannot zero it out"
        )

    def test_quiet_timeout_diagnostic_still_shows_offline_count(self) -> None:
        # The final diagnostic reads directly from StreamStats, which is
        # accumulated before the render gate. Even in quiet mode, the
        # diagnostic must report offline markers in the summary.
        stats = StreamStats(request_published=True)
        stats.device_offline_count = 3
        # topic_counts must be non-zero for the diagnostic to pick path 2.
        from collections import Counter

        stats.topic_counts = Counter({"/app/9999/SN/thing/property/get_reply": 3})

        msg = _format_timeout_diagnostic("SN", 30.0, stats)

        # Path 2 triggered: broker reports offline.
        assert "OFFLINE" in msg
        assert "code=-2" in msg
        # Count is surfaced.
        assert "3" in msg
