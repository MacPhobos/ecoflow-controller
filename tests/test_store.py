"""Tests for the SQLite store. Uses tmp_path so every test is isolated."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

import pytest

from ecoflow_delta.models import DeltaStatus
from ecoflow_delta.store import (
    get_recent_statuses,
    init_db,
    insert_status,
)


def _make_status(
    serial: str = "SN-TEST",
    *,
    ac: bool | None = True,
    dc: bool | None = False,
    when: datetime | None = None,
) -> DeltaStatus:
    return DeltaStatus(
        serial_number=serial,
        captured_at=when or datetime(2024, 6, 1, 12, 0, 0, tzinfo=UTC),
        battery_percent=80.5,
        input_watts=100.0,
        output_watts=42.0,
        solar_input_watts=20.0,
        grid_input_watts=None,
        ac_output_enabled=ac,
        dc_output_enabled=dc,
        raw_json={"soc": 80.5, "inputWatts": 100, "outputWatts": 42},
    )


class TestInitDb:
    def test_creates_database_file_and_parent_dirs(self, tmp_path: Path) -> None:
        db = tmp_path / "nested" / "subdir" / "ecoflow.sqlite3"
        init_db(db)
        assert db.exists()
        assert db.parent.is_dir()

    def test_is_idempotent(self, tmp_path: Path) -> None:
        db = tmp_path / "ecoflow.sqlite3"
        init_db(db)
        init_db(db)  # should not raise
        # Schema should still be intact.
        with closing(sqlite3.connect(str(db))) as conn:
            row = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='delta_status'"
            ).fetchone()
            assert row is not None

    def test_creates_expected_index(self, tmp_path: Path) -> None:
        db = tmp_path / "ecoflow.sqlite3"
        init_db(db)
        with closing(sqlite3.connect(str(db))) as conn:
            row = conn.execute(
                "SELECT name FROM sqlite_master WHERE type='index' "
                "AND name='idx_delta_status_serial_time'"
            ).fetchone()
            assert row is not None


class TestInsertStatus:
    def test_round_trips_a_reading(self, tmp_path: Path) -> None:
        db = tmp_path / "ecoflow.sqlite3"
        init_db(db)
        rowid = insert_status(db, _make_status())
        assert rowid >= 1

        rows = get_recent_statuses(db, "SN-TEST")
        assert len(rows) == 1
        row = rows[0]
        assert row["serial_number"] == "SN-TEST"
        assert row["battery_percent"] == pytest.approx(80.5)
        assert row["input_watts"] == pytest.approx(100.0)
        assert row["output_watts"] == pytest.approx(42.0)

    def test_stores_booleans_as_ints(self, tmp_path: Path) -> None:
        db = tmp_path / "ecoflow.sqlite3"
        init_db(db)
        insert_status(db, _make_status(ac=True, dc=False))
        rows = get_recent_statuses(db, "SN-TEST")
        assert rows[0]["ac_output_enabled"] == 1
        assert rows[0]["dc_output_enabled"] == 0

    def test_stores_none_boolean_as_null(self, tmp_path: Path) -> None:
        db = tmp_path / "ecoflow.sqlite3"
        init_db(db)
        insert_status(db, _make_status(ac=None, dc=None))
        rows = get_recent_statuses(db, "SN-TEST")
        assert rows[0]["ac_output_enabled"] is None
        assert rows[0]["dc_output_enabled"] is None

    def test_raw_json_round_trips_through_json(self, tmp_path: Path) -> None:
        db = tmp_path / "ecoflow.sqlite3"
        init_db(db)
        insert_status(db, _make_status())
        rows = get_recent_statuses(db, "SN-TEST")
        parsed = json.loads(rows[0]["raw_json"])
        assert parsed == {"soc": 80.5, "inputWatts": 100, "outputWatts": 42}

    def test_captured_at_stored_as_iso_string(self, tmp_path: Path) -> None:
        db = tmp_path / "ecoflow.sqlite3"
        init_db(db)
        when = datetime(2024, 6, 1, 12, 0, 0, tzinfo=UTC)
        insert_status(db, _make_status(when=when))
        rows = get_recent_statuses(db, "SN-TEST")
        # ISO-8601 + explicit +00:00 because tzinfo=UTC
        assert rows[0]["captured_at"] == when.isoformat()

    def test_get_recent_statuses_orders_most_recent_first(self, tmp_path: Path) -> None:
        db = tmp_path / "ecoflow.sqlite3"
        init_db(db)
        older = datetime(2024, 1, 1, 0, 0, 0, tzinfo=UTC)
        newer = datetime(2024, 12, 31, 23, 59, 59, tzinfo=UTC)
        insert_status(db, _make_status(when=older))
        insert_status(db, _make_status(when=newer))
        rows = get_recent_statuses(db, "SN-TEST", limit=10)
        assert rows[0]["captured_at"] == newer.isoformat()
        assert rows[1]["captured_at"] == older.isoformat()

    def test_get_recent_statuses_respects_limit(self, tmp_path: Path) -> None:
        db = tmp_path / "ecoflow.sqlite3"
        init_db(db)
        for i in range(5):
            insert_status(
                db,
                _make_status(when=datetime(2024, 1, 1, 0, 0, i, tzinfo=UTC)),
            )
        rows = get_recent_statuses(db, "SN-TEST", limit=3)
        assert len(rows) == 3

    def test_get_recent_statuses_filters_by_serial(self, tmp_path: Path) -> None:
        db = tmp_path / "ecoflow.sqlite3"
        init_db(db)
        insert_status(db, _make_status(serial="A"))
        insert_status(db, _make_status(serial="B"))
        assert len(get_recent_statuses(db, "A")) == 1
        assert len(get_recent_statuses(db, "B")) == 1
        assert len(get_recent_statuses(db, "C")) == 0
