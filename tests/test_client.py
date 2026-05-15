"""Tests for :mod:`ecoflow_delta.client`.

We don't exercise the HTTP path here (that needs network and credentials);
the signed-request pipeline is covered by ``test_signing.py``. What this
file *does* cover is the small but easy-to-break helpers — specifically
``device_from_list_entry``, which has to absorb real-world variation in
the EcoFlow ``/device/list`` response shape.

The example payloads below are taken from real responses captured during
verification runs, with the values stripped of identifying detail.
"""

from __future__ import annotations

from ecoflow_delta.client import EcoFlowClient


class TestDeviceFromListEntry:
    def test_delta_3_plus_shape_has_no_product_name(self) -> None:
        # Observed shape for a DELTA 3 Plus on the IoT Open API as of 2026:
        # only `deviceName`, `online`, and `sn` are present. There is no
        # `productName` or `model` field, so the name must fall back to
        # `deviceName` and the model must legitimately come back as None.
        entry = {
            "deviceName": "DELTA 3 Plus-XYZ",
            "online": 0,
            "sn": "P351ZAH4PGCJ0425",
        }
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.serial_number == "P351ZAH4PGCJ0425"
        assert device.name == "DELTA 3 Plus-XYZ"
        assert device.model is None
        assert device.online is False
        assert device.raw_json == entry

    def test_river_2_pro_shape_has_product_name(self) -> None:
        # Observed shape for a RIVER 2 Pro on the same account: this one
        # includes a `productName` field.
        entry = {
            "deviceName": "My RIVER",
            "online": 1,
            "productName": "RIVER 2 Pro",
            "sn": "R621ZAB6XG191844",
        }
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.serial_number == "R621ZAB6XG191844"
        # productName wins over deviceName.
        assert device.name == "RIVER 2 Pro"
        assert device.model is None
        assert device.online is True

    def test_name_resolution_priority_product_name_wins(self) -> None:
        entry = {
            "sn": "A",
            "productName": "from-productName",
            "deviceName": "from-deviceName",
            "name": "from-name",
        }
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.name == "from-productName"

    def test_name_resolution_priority_device_name_wins_when_no_product_name(
        self,
    ) -> None:
        entry = {
            "sn": "A",
            "deviceName": "from-deviceName",
            "name": "from-name",
        }
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.name == "from-deviceName"

    def test_name_resolution_falls_back_to_name(self) -> None:
        entry = {"sn": "A", "name": "from-name"}
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.name == "from-name"

    def test_name_is_none_when_no_name_keys_present(self) -> None:
        entry = {"sn": "A", "online": 1}
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.name is None

    def test_falls_back_to_serial_number_for_legacy_payload(self) -> None:
        # Older EcoFlow payloads used `serialNumber` instead of `sn`.
        entry = {"serialNumber": "LEGACY-SN", "productName": "Whatever"}
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.serial_number == "LEGACY-SN"

    def test_serial_number_is_empty_string_when_missing(self) -> None:
        entry = {"productName": "Floating Device"}
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.serial_number == ""

    def test_model_returns_none_when_neither_key_present(self) -> None:
        # The current real-world payloads omit `model` entirely; this is
        # not a bug, it's a documented gap.
        entry = {"sn": "A", "deviceName": "Whatever", "online": 1}
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.model is None

    def test_model_uses_model_key_if_present(self) -> None:
        entry = {"sn": "A", "model": "DELTA3-PLUS-EU"}
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.model == "DELTA3-PLUS-EU"

    def test_model_falls_back_to_product_type(self) -> None:
        entry = {"sn": "A", "productType": "delta-3-plus"}
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.model == "delta-3-plus"

    def test_online_coerces_int_zero_to_false(self) -> None:
        # The live API uses 0/1 ints for `online`; verified in samples.
        entry = {"sn": "A", "online": 0}
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.online is False

    def test_online_coerces_int_one_to_true(self) -> None:
        entry = {"sn": "A", "online": 1}
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.online is True

    def test_online_passthrough_for_bool(self) -> None:
        # If a future payload ever uses real booleans, accept them.
        entry = {"sn": "A", "online": True}
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.online is True

    def test_online_is_none_when_missing(self) -> None:
        entry = {"sn": "A"}
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.online is None

    def test_online_is_none_when_unknown_type(self) -> None:
        # If the field is a weird shape (string, dict...), we report
        # `None` rather than guessing.
        entry = {"sn": "A", "online": "yes"}
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.online is None

    def test_raw_json_is_preserved_verbatim(self) -> None:
        entry = {
            "sn": "A",
            "deviceName": "x",
            "online": 1,
            "extraField": {"nested": True},
        }
        device = EcoFlowClient.device_from_list_entry(entry)
        assert device.raw_json == entry
