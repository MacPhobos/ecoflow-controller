"""Tiny SQLite store for persisted DELTA 3 Plus telemetry readings.

Function-based (not a class) because there's exactly one schema and zero
runtime state worth holding onto. The functions are idempotent and safe
to call from multiple processes; SQLite handles the locking.
"""

from __future__ import annotations

import contextlib
import json
import sqlite3
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from .errors import EcoFlowError
from .models import DeltaStatus

_SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS delta_status (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        serial_number TEXT NOT NULL,
        captured_at TEXT NOT NULL,
        battery_percent REAL,
        input_watts REAL,
        output_watts REAL,
        solar_input_watts REAL,
        grid_input_watts REAL,
        ac_output_enabled INTEGER,
        dc_output_enabled INTEGER,
        raw_json TEXT NOT NULL
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_delta_status_serial_time
        ON delta_status(serial_number, captured_at)
    """,
)


def init_db(db_path: Path) -> None:
    """Create the schema at ``db_path`` if it does not already exist.

    Idempotent. The parent directory is created if missing. Any underlying
    ``sqlite3.Error`` is wrapped in :class:`EcoFlowError` so callers can
    catch a single exception family.
    """
    try:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        with _connect(db_path) as conn:
            for stmt in _SCHEMA_STATEMENTS:
                conn.execute(stmt)
            conn.commit()
    except sqlite3.Error as exc:  # pragma: no cover — hard to trigger in tests
        raise EcoFlowError(f"failed to initialize database at {db_path}: {exc}") from exc


def insert_status(db_path: Path, status: DeltaStatus) -> int:
    """Insert one normalized reading. Returns the new ``rowid``.

    Booleans are stored as 0/1 in INTEGER columns. ``captured_at`` is
    serialized as an ISO-8601 UTC string so it sorts correctly in SQL.
    ``raw_json`` is JSON-encoded as a TEXT column.
    """
    try:
        with _connect(db_path) as conn:
            cur = conn.execute(
                """
                INSERT INTO delta_status (
                    serial_number,
                    captured_at,
                    battery_percent,
                    input_watts,
                    output_watts,
                    solar_input_watts,
                    grid_input_watts,
                    ac_output_enabled,
                    dc_output_enabled,
                    raw_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    status.serial_number,
                    status.captured_at.isoformat(),
                    status.battery_percent,
                    status.input_watts,
                    status.output_watts,
                    status.solar_input_watts,
                    status.grid_input_watts,
                    _bool_to_int(status.ac_output_enabled),
                    _bool_to_int(status.dc_output_enabled),
                    json.dumps(status.raw_json, separators=(",", ":"), sort_keys=True),
                ),
            )
            conn.commit()
            rowid = cur.lastrowid
            if rowid is None:  # pragma: no cover — SQLite always returns one
                raise EcoFlowError("INSERT returned no rowid")
            return rowid
    except sqlite3.Error as exc:
        raise EcoFlowError(f"failed to insert status into {db_path}: {exc}") from exc


def get_recent_statuses(
    db_path: Path,
    serial_number: str,
    limit: int = 10,
) -> list[dict[str, Any]]:
    """Return the most recent ``limit`` readings for ``serial_number``.

    Intended for testing and ad-hoc debugging — the CLI does not call this.
    """
    try:
        with _connect(db_path) as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                """
                SELECT *
                FROM delta_status
                WHERE serial_number = ?
                ORDER BY captured_at DESC
                LIMIT ?
                """,
                (serial_number, limit),
            ).fetchall()
            return [dict(row) for row in rows]
    except sqlite3.Error as exc:
        raise EcoFlowError(f"failed to read statuses from {db_path}: {exc}") from exc


@contextlib.contextmanager
def _connect(db_path: Path) -> Iterator[sqlite3.Connection]:
    """Open a connection with sane defaults and guarantee it gets closed.

    Python's ``sqlite3.Connection`` is a context manager already, but its
    ``__exit__`` only commits/rollbacks — it doesn't *close*. Without an
    explicit ``close()`` the garbage collector eventually does it and
    pytest treats the resulting ``ResourceWarning`` as an error under our
    strict warning filter. Wrap our own.
    """
    # ``str(db_path)`` because sqlite3 in 3.12 still complains about pathlib
    # objects in some build configurations.
    conn = sqlite3.connect(str(db_path))
    try:
        yield conn
    finally:
        conn.close()


def _bool_to_int(value: bool | None) -> int | None:
    """Map ``True``/``False``/``None`` to 1/0/``None`` for SQLite INTEGER columns."""
    if value is None:
        return None
    return 1 if value else 0
