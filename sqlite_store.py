"""Thread-safe SQLite buffer and failed-records store."""

from datetime import datetime
import json
import math
import os
import sqlite3
import threading
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

if os.name == "nt":
    import msvcrt
else:
    import fcntl


class SingleInstanceError(RuntimeError):
    """Raised when another instance already holds the SQLite database lock."""


class SingleInstanceLock:
    """Cross-process non-blocking file lock to prevent two instances sharing one SQLite DB."""

    def __init__(self, db_path: str):
        self.lock_path = f"{db_path}.lock"
        self._fp = None

    @staticmethod
    def _read_holder_info(fp) -> Optional[Dict[str, Any]]:
        """Read PID and start time stored after the 1-byte lock marker at offset 0."""
        try:
            fp.seek(1)
            raw = fp.read().decode("utf-8", errors="replace").strip()
            if not raw:
                return None
            data = json.loads(raw)
            if isinstance(data, dict):
                return data
        except (OSError, ValueError):
            pass
        return None

    def acquire(self) -> None:
        parent = os.path.dirname(self.lock_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        # Open without O_APPEND so byte-0 locking and offset-1 metadata reads/writes
        # work consistently on Windows (mandatory byte-range lock on byte 0 only).
        fd = os.open(self.lock_path, os.O_CREAT | os.O_RDWR, 0o666)
        fp = os.fdopen(fd, "r+b", buffering=0)
        try:
            if os.name == "nt":
                fp.seek(0)
                msvcrt.locking(fp.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            started_at = datetime.now().astimezone().isoformat(timespec="seconds")
            payload = json.dumps({"pid": os.getpid(), "started_at": started_at}).encode("utf-8")
            fp.seek(0)
            fp.truncate(0)
            fp.write(b"\n" + payload)
            fp.flush()
            self._fp = fp
        except OSError as exc:
            holder = self._read_holder_info(fp)
            fp.close()
            if holder and "pid" in holder:
                pid = holder.get("pid")
                started = holder.get("started_at", "unknown")
                msg = (
                    f"Another instance is already running "
                    f"(PID {pid}, started {started}; lock held on {self.lock_path})"
                )
            else:
                msg = f"Another instance is already running (lock held on {self.lock_path})"
            raise SingleInstanceError(msg) from exc

    def release(self) -> None:
        if self._fp is None:
            return
        try:
            if os.name == "nt":
                self._fp.seek(0)
                msvcrt.locking(self._fp.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(self._fp.fileno(), fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            try:
                self._fp.close()
            except OSError:
                pass
            self._fp = None


FLOAT_FIELDS = (
    "total_watts",
    "power_factor",
    "VLL_average",
    "VLN_average",
    "avg_ampere",
    "kwh",
)


def values_match(local_row: Dict[str, Any], remote_row: Dict[str, Any]) -> bool:
    """Compare a local reading dict against a MySQL/existing row dict.

    Uses tolerance for 32-bit MySQL FLOAT vs 64-bit Python/SQLite REAL precision.
    """
    if str(local_row.get("meter_name", "")).strip() != str(remote_row.get("meter_name", "")).strip():
        return False
    for field in FLOAT_FIELDS:
        try:
            a = float(local_row[field])
            b = float(remote_row[field])
        except (KeyError, TypeError, ValueError):
            return False
        if not (math.isfinite(a) and math.isfinite(b)):
            return False
        if not math.isclose(a, b, rel_tol=1e-5, abs_tol=1e-4):
            return False
    return True


class SQLiteStore:
    """Manages local SQLite storage with WAL mode for concurrent collection and sync."""

    def __init__(self, db_path: str, timezone_name: str = "Asia/Kolkata"):
        self.db_path = db_path
        self.tz = ZoneInfo(timezone_name)
        self._lock = threading.Lock()
        parent = os.path.dirname(db_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=30000;")
        return conn

    def _init_db(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS meter_readings (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            meter_id TEXT NOT NULL,
                            meter_name TEXT NOT NULL,
                            total_watts REAL NOT NULL,
                            power_factor REAL NOT NULL,
                            VLL_average REAL NOT NULL,
                            VLN_average REAL NOT NULL,
                            avg_ampere REAL NOT NULL,
                            kwh REAL NOT NULL,
                            dt TEXT NOT NULL,
                            created_at TEXT NOT NULL,
                            UNIQUE(meter_id, dt)
                        )
                        """
                    )
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS failed_records (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            original_id INTEGER,
                            meter_id TEXT,
                            meter_name TEXT,
                            total_watts REAL,
                            power_factor REAL,
                            VLL_average REAL,
                            VLN_average REAL,
                            avg_ampere REAL,
                            kwh REAL,
                            dt TEXT,
                            reason TEXT NOT NULL,
                            existing_mysql_values TEXT,
                            failed_at TEXT NOT NULL
                        )
                        """
                    )
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS plc_connection_events (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            plc_identifier TEXT NOT NULL,
                            plc_name TEXT NOT NULL,
                            status TEXT NOT NULL,
                            disconnected_time TEXT NOT NULL,
                            reconnected_time TEXT,
                            disconnection_email_sent INTEGER NOT NULL DEFAULT 0,
                            reconnection_email_sent INTEGER NOT NULL DEFAULT 0,
                            mysql_synced INTEGER NOT NULL DEFAULT 0,
                            updated_at TEXT NOT NULL
                        )
                        """
                    )
                    cols = {
                        r[1]
                        for r in conn.execute("PRAGMA table_info(plc_connection_events)").fetchall()
                    }
                    if "mysql_synced" not in cols:
                        conn.execute(
                            "ALTER TABLE plc_connection_events ADD COLUMN mysql_synced INTEGER NOT NULL DEFAULT 0"
                        )
            finally:
                conn.close()

    def now_str(self) -> str:
        """Return current timestamp formatted consistently in the configured timezone."""
        return datetime.now(self.tz).strftime("%Y-%m-%d %H:%M:%S")

    def save_readings(self, readings: List[Dict[str, Any]]) -> Tuple[int, int, int]:
        """Persist readings to SQLite in a single transaction.

        Returns (inserted_count, identical_duplicate_count, conflict_count).
        Raises sqlite3.Error if the write fails.
        """
        if not readings:
            return (0, 0, 0)

        created_at = self.now_str()
        inserted = 0
        identical_dups = 0
        conflicts = 0

        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    for row in readings:
                        try:
                            conn.execute(
                                """
                                INSERT INTO meter_readings (
                                    meter_id, meter_name, total_watts, power_factor,
                                    VLL_average, VLN_average, avg_ampere, kwh, dt, created_at
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                (
                                    row["meter_id"],
                                    row["meter_name"],
                                    row["total_watts"],
                                    row["power_factor"],
                                    row["VLL_average"],
                                    row["VLN_average"],
                                    row["avg_ampere"],
                                    row["kwh"],
                                    row["dt"],
                                    created_at,
                                ),
                            )
                            inserted += 1
                        except sqlite3.IntegrityError as exc:
                            err_msg = str(exc)
                            if "UNIQUE constraint failed" in err_msg:
                                existing = conn.execute(
                                    """
                                    SELECT meter_id, meter_name, total_watts, power_factor,
                                           VLL_average, VLN_average, avg_ampere, kwh, dt
                                    FROM meter_readings
                                    WHERE meter_id = ? AND dt = ?
                                    """,
                                    (row["meter_id"], row["dt"]),
                                ).fetchone()
                                if existing and values_match(row, dict(existing)):
                                    identical_dups += 1
                                    continue
                                reason = "Local SQLite duplicate key with differing values"
                                existing_json = json.dumps(dict(existing)) if existing else None
                            else:
                                reason = f"SQLite IntegrityError: {err_msg}"
                                existing_json = None

                            conn.execute(
                                """
                                INSERT INTO failed_records (
                                    original_id, meter_id, meter_name, total_watts, power_factor,
                                    VLL_average, VLN_average, avg_ampere, kwh, dt,
                                    reason, existing_mysql_values, failed_at
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                (
                                    None,
                                    row.get("meter_id"),
                                    row.get("meter_name"),
                                    row.get("total_watts"),
                                    row.get("power_factor"),
                                    row.get("VLL_average"),
                                    row.get("VLN_average"),
                                    row.get("avg_ampere"),
                                    row.get("kwh"),
                                    row.get("dt"),
                                    reason,
                                    existing_json,
                                    created_at,
                                ),
                            )
                            conflicts += 1
                return (inserted, identical_dups, conflicts)
            finally:
                conn.close()

    def get_pending_batch(self, limit: int = 100) -> List[Dict[str, Any]]:
        """Fetch oldest pending rows up to limit."""
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    """
                    SELECT id, meter_id, meter_name, total_watts, power_factor,
                           VLL_average, VLN_average, avg_ampere, kwh, dt, created_at
                    FROM meter_readings
                    ORDER BY id ASC
                    LIMIT ?
                    """,
                    (limit,),
                ).fetchall()
                return [dict(r) for r in rows]
            finally:
                conn.close()

    def delete_synced_ids(self, ids: List[int]) -> int:
        """Delete rows from meter_readings ONLY after MySQL commit & confirmation."""
        if not ids:
            return 0
        placeholders = ",".join(["?"] * len(ids))
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    cur = conn.execute(
                        f"DELETE FROM meter_readings WHERE id IN ({placeholders})",
                        ids,
                    )
                    return cur.rowcount
            finally:
                conn.close()

    def move_to_failed(
        self,
        row: Dict[str, Any],
        reason: str,
        existing_mysql_values: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Move an invalid or conflicting row to failed_records and remove from pending."""
        failed_at = self.now_str()
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    conn.execute(
                        """
                        INSERT INTO failed_records (
                            original_id, meter_id, meter_name, total_watts, power_factor,
                            VLL_average, VLN_average, avg_ampere, kwh, dt,
                            reason, existing_mysql_values, failed_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            row.get("id"),
                            row.get("meter_id"),
                            row.get("meter_name"),
                            row.get("total_watts"),
                            row.get("power_factor"),
                            row.get("VLL_average"),
                            row.get("VLN_average"),
                            row.get("avg_ampere"),
                            row.get("kwh"),
                            row.get("dt"),
                            reason,
                            json.dumps(existing_mysql_values, default=str) if existing_mysql_values else None,
                            failed_at,
                        ),
                    )
                    if row.get("id") is not None:
                        conn.execute("DELETE FROM meter_readings WHERE id = ?", (row["id"],))
            finally:
                conn.close()

    def count_pending(self) -> int:
        with self._lock:
            conn = self._connect()
            try:
                return int(conn.execute("SELECT COUNT(*) FROM meter_readings").fetchone()[0])
            finally:
                conn.close()

    def count_failed(self) -> int:
        with self._lock:
            conn = self._connect()
            try:
                return int(conn.execute("SELECT COUNT(*) FROM failed_records").fetchone()[0])
            finally:
                conn.close()

    def get_open_plc_event(
        self, plc_identifier: str, plc_name: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """Return the latest open (disconnected) event by plc_identifier, or fallback to plc_name."""
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    """
                    SELECT id, plc_identifier, plc_name, status, disconnected_time,
                           reconnected_time, disconnection_email_sent, reconnection_email_sent, updated_at
                    FROM plc_connection_events
                    WHERE plc_identifier = ? AND status = 'disconnected'
                    ORDER BY id DESC
                    LIMIT 1
                    """,
                    (plc_identifier,),
                ).fetchone()
                if row is None and plc_name:
                    row = conn.execute(
                        """
                        SELECT id, plc_identifier, plc_name, status, disconnected_time,
                               reconnected_time, disconnection_email_sent, reconnection_email_sent, updated_at
                        FROM plc_connection_events
                        WHERE plc_name = ? AND status = 'disconnected'
                        ORDER BY id DESC
                        LIMIT 1
                        """,
                        (plc_name,),
                    ).fetchone()
                return dict(row) if row else None
            finally:
                conn.close()

    def update_open_plc_identifier(
        self, event_id: int, plc_identifier: str, plc_name: str
    ) -> Optional[Dict[str, Any]]:
        """Update plc_identifier/plc_name on an existing open event (e.g. after .env Net ID fix)."""
        now_val = self.now_str()
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    conn.execute(
                        """
                        UPDATE plc_connection_events
                        SET plc_identifier = ?,
                            plc_name = ?,
                            mysql_synced = 0,
                            updated_at = ?
                        WHERE id = ?
                        """,
                        (plc_identifier, plc_name, now_val, event_id),
                    )
                    row = conn.execute(
                        """
                        SELECT id, plc_identifier, plc_name, status, disconnected_time,
                               reconnected_time, disconnection_email_sent, reconnection_email_sent, updated_at
                        FROM plc_connection_events
                        WHERE id = ?
                        """,
                        (event_id,),
                    ).fetchone()
                    return dict(row) if row else None
            finally:
                conn.close()

    def record_plc_disconnect(
        self,
        plc_identifier: str,
        plc_name: str,
        disconnected_time: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Record a PLC disconnection event if one is not already open; return the event row."""
        now_val = self.now_str()
        disc_time = disconnected_time or now_val
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    existing = conn.execute(
                        """
                        SELECT id, plc_identifier, plc_name, status, disconnected_time,
                               reconnected_time, disconnection_email_sent, reconnection_email_sent, updated_at
                        FROM plc_connection_events
                        WHERE plc_identifier = ? AND status = 'disconnected'
                        ORDER BY id DESC
                        LIMIT 1
                        """,
                        (plc_identifier,),
                    ).fetchone()
                    if existing:
                        return dict(existing)
                    cur = conn.execute(
                        """
                        INSERT INTO plc_connection_events (
                            plc_identifier, plc_name, status, disconnected_time,
                            reconnected_time, disconnection_email_sent, reconnection_email_sent, updated_at
                        ) VALUES (?, ?, 'disconnected', ?, NULL, 0, 0, ?)
                        """,
                        (plc_identifier, plc_name, disc_time, now_val),
                    )
                    row = conn.execute(
                        """
                        SELECT id, plc_identifier, plc_name, status, disconnected_time,
                               reconnected_time, disconnection_email_sent, reconnection_email_sent, updated_at
                        FROM plc_connection_events
                        WHERE id = ?
                        """,
                        (cur.lastrowid,),
                    ).fetchone()
                    return dict(row)
            finally:
                conn.close()

    def record_plc_reconnect(
        self,
        plc_identifier: str,
        plc_name: str,
        reconnected_time: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Close the latest open disconnected event for plc_identifier (or plc_name fallback) and return it."""
        now_val = self.now_str()
        rec_time = reconnected_time or now_val
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    existing = conn.execute(
                        """
                        SELECT id
                        FROM plc_connection_events
                        WHERE plc_identifier = ? AND status = 'disconnected'
                        ORDER BY id DESC
                        LIMIT 1
                        """,
                        (plc_identifier,),
                    ).fetchone()
                    if not existing and plc_name:
                        existing = conn.execute(
                            """
                            SELECT id
                            FROM plc_connection_events
                            WHERE plc_name = ? AND status = 'disconnected'
                            ORDER BY id DESC
                            LIMIT 1
                            """,
                            (plc_name,),
                        ).fetchone()
                    if not existing:
                        return None
                    event_id = existing["id"]
                    conn.execute(
                        """
                        UPDATE plc_connection_events
                        SET status = 'connected',
                            plc_identifier = ?,
                            plc_name = ?,
                            reconnected_time = ?,
                            mysql_synced = 0,
                            updated_at = ?
                        WHERE id = ?
                        """,
                        (plc_identifier, plc_name, rec_time, now_val, event_id),
                    )
                    row = conn.execute(
                        """
                        SELECT id, plc_identifier, plc_name, status, disconnected_time,
                               reconnected_time, disconnection_email_sent, reconnection_email_sent, updated_at
                        FROM plc_connection_events
                        WHERE id = ?
                        """,
                        (event_id,),
                    ).fetchone()
                    return dict(row) if row else None
            finally:
                conn.close()

    def mark_plc_email_sent(self, event_id: int, kind: str) -> None:
        """Mark disconnection_email_sent or reconnection_email_sent = 1 for an event."""
        if kind == "disconnection":
            col = "disconnection_email_sent"
        elif kind == "reconnection":
            col = "reconnection_email_sent"
        else:
            raise ValueError(f"Unknown email kind: {kind!r}")
        now_val = self.now_str()
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    conn.execute(
                        f"UPDATE plc_connection_events SET {col} = 1, mysql_synced = 0, updated_at = ? WHERE id = ?",
                        (now_val, event_id),
                    )
            finally:
                conn.close()

    def get_pending_plc_email_events(self) -> List[Dict[str, Any]]:
        """Return all events that still have unsent disconnection or reconnection emails."""
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    """
                    SELECT id, plc_identifier, plc_name, status, disconnected_time,
                           reconnected_time, disconnection_email_sent, reconnection_email_sent, updated_at
                    FROM plc_connection_events
                    WHERE disconnection_email_sent = 0
                       OR (status = 'connected' AND reconnection_email_sent = 0)
                    ORDER BY id ASC
                    """
                ).fetchall()
                return [dict(r) for r in rows]
            finally:
                conn.close()

    def get_unsynced_plc_events(self, limit: int = 100) -> List[Dict[str, Any]]:
        """Return plc_connection_events rows not yet synced to MySQL."""
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    """
                    SELECT id, plc_identifier, plc_name, status, disconnected_time,
                           reconnected_time, disconnection_email_sent, reconnection_email_sent, updated_at
                    FROM plc_connection_events
                    WHERE mysql_synced = 0
                    ORDER BY id ASC
                    LIMIT ?
                    """,
                    (limit,),
                ).fetchall()
                return [dict(r) for r in rows]
            finally:
                conn.close()

    def mark_plc_events_mysql_synced(self, event_ids: List[int]) -> int:
        """Mark plc_connection_events rows as synced to MySQL."""
        if not event_ids:
            return 0
        placeholders = ",".join(["?"] * len(event_ids))
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    cur = conn.execute(
                        f"UPDATE plc_connection_events SET mysql_synced = 1 WHERE id IN ({placeholders})",
                        event_ids,
                    )
                    return cur.rowcount
            finally:
                conn.close()
