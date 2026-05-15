"""Tests for the Pydantic models and normalization helpers.

The normalization tests deliberately use several different JSON shapes
because the whole point of the candidate-paths design is to handle that
variability without code changes.
"""

from __future__ import annotations

from datetime import UTC, datetime

from ecoflow_delta.models import (
    DeltaStatus,
    EcoFlowDevice,
    first_present,
    get_by_path,
    normalize_status,
)

# ---------------------------------------------------------------------------
# get_by_path
# ---------------------------------------------------------------------------


class TestGetByPath:
    def test_returns_value_for_present_top_level_key(self) -> None:
        assert get_by_path({"a": 1}, "a") == 1

    def test_returns_value_for_present_nested_key(self) -> None:
        data = {"a": {"b": {"c": 42}}}
        assert get_by_path(data, "a.b.c") == 42

    def test_returns_none_for_missing_top_level_key(self) -> None:
        assert get_by_path({"a": 1}, "b") is None

    def test_returns_none_for_missing_nested_key(self) -> None:
        assert get_by_path({"a": {"b": 1}}, "a.c") is None

    def test_returns_none_when_intermediate_is_not_mapping(self) -> None:
        # Walking through a list should fail soft, not raise.
        data = {"a": [1, 2, 3]}
        assert get_by_path(data, "a.b") is None

    def test_returns_none_when_intermediate_is_scalar(self) -> None:
        data = {"a": "string"}
        assert get_by_path(data, "a.b") is None

    def test_preserves_false_and_zero(self) -> None:
        # A False / 0 / "" value at the leaf is *not* the same as missing.
        assert get_by_path({"a": False}, "a") is False
        assert get_by_path({"a": 0}, "a") == 0


# ---------------------------------------------------------------------------
# first_present
# ---------------------------------------------------------------------------


class TestFirstPresent:
    def test_returns_first_non_none_value(self) -> None:
        data = {"a": None, "b": 2, "c": 3}
        assert first_present(data, ["a", "b", "c"]) == 2

    def test_returns_none_when_all_paths_missing(self) -> None:
        data = {"x": 1}
        assert first_present(data, ["a", "b", "c"]) is None

    def test_handles_nested_paths(self) -> None:
        data = {"outer": {"inner": 99}}
        assert first_present(data, ["a", "outer.inner", "b"]) == 99


# ---------------------------------------------------------------------------
# normalize_status — different response shapes
# ---------------------------------------------------------------------------


class TestNormalizeStatus:
    def test_top_level_fields_resolve(self) -> None:
        raw = {
            "soc": 87,
            "inputWatts": 250.5,
            "outputWatts": 120,
            "solarInputWatts": 80,
            "gridInputWatts": 0,
            "acOutputEnabled": True,
            "dcOutputEnabled": False,
        }
        status = normalize_status("SN-1", raw)
        assert status.battery_percent == 87.0
        assert status.input_watts == 250.5
        assert status.output_watts == 120.0
        assert status.solar_input_watts == 80.0
        assert status.grid_input_watts == 0.0
        assert status.ac_output_enabled is True
        assert status.dc_output_enabled is False
        assert status.missing_fields() == []

    def test_nested_under_data_params(self) -> None:
        raw = {
            "data": {
                "params": {
                    "soc": 50,
                    "inputWatts": 100,
                    "outputWatts": 200,
                }
            }
        }
        status = normalize_status("SN-2", raw)
        assert status.battery_percent == 50.0
        assert status.input_watts == 100.0
        assert status.output_watts == 200.0
        # Fields without a candidate at this path stay None.
        assert status.solar_input_watts is None
        assert status.grid_input_watts is None
        assert "solar_input_watts" in status.missing_fields()

    def test_bms_master_and_pd_paths(self) -> None:
        raw = {
            "data": {
                "bmsMaster": {"soc": 33},
                "pd": {
                    "wattsInputSum": 75,
                    "wattsOutputSum": 25,
                    "dcOutState": 1,
                },
                "inv": {"cfgAcEnabled": 0},
            }
        }
        status = normalize_status("SN-3", raw)
        assert status.battery_percent == 33.0
        assert status.input_watts == 75.0
        assert status.output_watts == 25.0
        assert status.dc_output_enabled is True  # coerced from 1
        assert status.ac_output_enabled is False  # coerced from 0

    def test_empty_payload_yields_all_missing(self) -> None:
        status = normalize_status("SN-empty", {})
        # All normalized fields should be None.
        assert status.battery_percent is None
        assert status.input_watts is None
        assert status.output_watts is None
        assert status.ac_output_enabled is None
        assert status.dc_output_enabled is None
        # raw_json is preserved, even though it's empty.
        assert status.raw_json == {}
        assert set(status.missing_fields()) == {
            "battery_percent",
            "input_watts",
            "output_watts",
            "solar_input_watts",
            "grid_input_watts",
            "ac_output_enabled",
            "dc_output_enabled",
        }

    def test_numeric_string_inputs_are_coerced(self) -> None:
        raw = {"soc": "76.5", "inputWatts": "10"}
        status = normalize_status("SN-str", raw)
        assert status.battery_percent == 76.5
        assert status.input_watts == 10.0

    def test_dict_value_at_candidate_path_falls_through(self) -> None:
        # ``soc`` is the first candidate; if it's a dict (e.g. {"value": 42}),
        # we should skip it and try the next candidate path.
        raw = {
            "soc": {"value": 42},  # not coercible
            "batterySoc": 60,  # second candidate; should win
        }
        status = normalize_status("SN-dict", raw)
        assert status.battery_percent == 60.0

    def test_captured_at_defaults_to_utc_aware_now(self) -> None:
        status = normalize_status("SN-time", {})
        # tz-aware in UTC
        assert status.captured_at.tzinfo is not None
        assert status.captured_at.utcoffset() == UTC.utcoffset(None)

    def test_captured_at_can_be_overridden(self) -> None:
        pinned = datetime(2024, 6, 1, 12, 0, 0, tzinfo=UTC)
        status = normalize_status("SN-time2", {}, captured_at=pinned)
        assert status.captured_at == pinned

    def test_serialization_round_trip(self) -> None:
        pinned = datetime(2024, 6, 1, 12, 0, 0, tzinfo=UTC)
        original = normalize_status(
            "SN-rt",
            {"soc": 80, "inputWatts": 50},
            captured_at=pinned,
        )
        dumped = original.model_dump_json()
        restored = DeltaStatus.model_validate_json(dumped)
        assert restored.serial_number == original.serial_number
        assert restored.battery_percent == original.battery_percent
        assert restored.input_watts == original.input_watts
        assert restored.captured_at == original.captured_at


# ---------------------------------------------------------------------------
# EcoFlowDevice
# ---------------------------------------------------------------------------


class TestEcoFlowDevice:
    def test_minimal_construction(self) -> None:
        d = EcoFlowDevice(serial_number="DELTA-1")
        assert d.serial_number == "DELTA-1"
        assert d.name is None
        assert d.raw_json == {}

    def test_full_construction(self) -> None:
        d = EcoFlowDevice(
            serial_number="DELTA-1",
            name="Cabin",
            model="DELTA3 Plus",
            online=True,
            raw_json={"some": "data"},
        )
        assert d.online is True
        assert d.raw_json["some"] == "data"
