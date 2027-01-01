"""Thread-safe SQLite buffer, failed-records store, email outbox, and operational alerts."""

from datetime import datetime
import json
import math
import os
import shutil
import sqlite3
import threading
import uuid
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

# Per-parameter comparison tolerances (accounting for 32-bit MySQL FLOAT vs 64-bit Python/SQLite REAL).
# kwh uses rel_tol=1e-5, abs_tol=0.01 to accommodate 32-bit MySQL FLOAT rounding on large cumulative totals.
PARAM_TOLERANCES: Dict[str, Tuple[float, float]] = {
    "kwh": (1e-5, 0.01),
    "total_watts": (1e-5, 0.5),
    "power_factor": (0.0, 0.001),
    "VLL_average": (1e-5, 0.05),
    "VLN_average": (1e-5, 0.05),
    "avg_ampere": (1e-5, 0.01),
}

# Electrical plausibility limits (flag suspicious readings without modifying them).
PLAUSIBILITY_LIMITS: Dict[str, Tuple[float, float]] = {
    "kwh": (0.0, 1e12),
    "power_factor": (-1.0, 1.0),
    "VLL_average": (0.0, 1500.0),
    "VLN_average": (0.0, 1000.0),
    "avg_ampere": (0.0, 10000.0),
    "total_watts": (-1e7, 1e7),
}


def check_electrical_plausibility(
    row: Dict[str, Any], prev_kwh: Optional[float] = None
) -> List[str]:
    """Return a list of plausibility warning strings for suspicious values (never mutates row)."""
    warnings: List[str] = []
    for field, (low, high) in PLAUSIBILITY_LIMITS.items():
        val = row.get(field)
        if val is None:
            continue
        try:
            fval = float(val)
        except (TypeError, ValueError):
            warnings.append(f"{field} non-numeric ({val!r})")
            continue
        if not math.isfinite(fval):
            warnings.append(f"{field} non-finite ({val!r})")
            continue
        if fval < low or fval > high:
            warnings.append(f"{field}={fval} outside [{low}, {high}]")

    if prev_kwh is not None and row.get("kwh") is not None:
        try:
            cur_kwh = float(row["kwh"])
            if math.isfinite(cur_kwh) and math.isfinite(prev_kwh) and cur_kwh < (prev_kwh - 0.01):
                warnings.append(f"kwh decreased from {prev_kwh} to {cur_kwh}")
        except (TypeError, ValueError):
            pass
    return warnings


def explain_value_mismatches(local_row: Dict[str, Any], remote_row: Dict[str, Any]) -> List[str]:
    """Return human-readable field mismatch descriptions between a local reading and a remote row."""
    mismatches: List[str] = []
    local_name = str(local_row.get("meter_name", "")).strip()
    remote_name = str(remote_row.get("meter_name", "")).strip()
    if local_name != remote_name:
        mismatches.append(f"meter_name: local={local_name!r} remote={remote_name!r}")
    for field in FLOAT_FIELDS:
        raw_a = local_row.get(field)
        raw_b = remote_row.get(field)
        if raw_a is None and raw_b is None:
            continue
        if raw_a is None or raw_b is None:
            mismatches.append(f"{field}: local={raw_a!r} remote={raw_b!r}")
            continue
        try:
            a = float(raw_a)
            b = float(raw_b)
        except (TypeError, ValueError):
            mismatches.append(f"{field}: local={raw_a!r} remote={raw_b!r}")
            continue
        if not (math.isfinite(a) and math.isfinite(b)):
            mismatches.append(f"{field}: local={raw_a!r} remote={raw_b!r}")
            continue
        rel_tol, abs_tol = PARAM_TOLERANCES.get(field, (1e-5, 1e-4))
        if not math.isclose(a, b, rel_tol=rel_tol, abs_tol=abs_tol):
            mismatches.append(f"{field}: local={a} remote={b}")
    return mismatches


def values_match(local_row: Dict[str, Any], remote_row: Dict[str, Any]) -> bool:
    """Compare a local reading dict against a MySQL/existing row dict using per-parameter tolerances."""
    return not explain_value_mismatches(local_row, remote_row)


class SQLiteStore:
    """Manages local SQLite storage with WAL + synchronous=FULL for crash/power-loss durability."""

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
        conn.execute("PRAGMA synchronous=FULL;")
        conn.execute("PRAGMA busy_timeout=30000;")
        return conn

    def _backup_before_migration(self) -> Optional[str]:
        """Create a timestamped backup of the SQLite file (plus WAL/SHM if present) before migrating."""
        if not os.path.isfile(self.db_path) or os.path.getsize(self.db_path) == 0:
            return None
        ts = datetime.now(self.tz).strftime("%Y%m%d_%H%M%S")
        backup_path = f"{self.db_path}.pre_v4_{ts}.bak"
        # Checkpoint any existing WAL before copying
        try:
            tmp_conn = sqlite3.connect(self.db_path, timeout=10.0)
            tmp_conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            tmp_conn.close()
        except sqlite3.Error:
            pass
        shutil.copy2(self.db_path, backup_path)
        return backup_path

    def _table_needs_nullable_migration(self, conn: sqlite3.Connection, table_name: str) -> bool:
        info = conn.execute(f"PRAGMA table_info({table_name})").fetchall()
        if not info:
            return False
        cols = {row[1]: row for row in info}
        if "is_partial" not in cols or "missing_fields" not in cols:
            return True
        for f in FLOAT_FIELDS:
            if f in cols and int(cols[f][3]) == 1:  # notnull == 1
                return True
        return False

    def _init_db(self) -> None:
        with self._lock:
            conn = self._connect()
            try:
                existing_tables = {
                    r[0]
                    for r in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                }
                needs_readings_mig = "meter_readings" in existing_tables and self._table_needs_nullable_migration(
                    conn, "meter_readings"
                )
                needs_failed_mig = "failed_records" in existing_tables and self._table_needs_nullable_migration(
                    conn, "failed_records"
                )
                plc_cols = (
                    {r[1] for r in conn.execute("PRAGMA table_info(plc_connection_events)").fetchall()}
                    if "plc_connection_events" in existing_tables
                    else set()
                )
                needs_plc_mig = bool(plc_cols) and (
                    "event_uuid" not in plc_cols
                    or "revision" not in plc_cols
                    or "synced_revision" not in plc_cols
                    or "mysql_synced" not in plc_cols
                )

                if needs_readings_mig or needs_failed_mig or needs_plc_mig:
                    conn.close()
                    self._backup_before_migration()
                    conn = self._connect()

                with conn:
                    if "meter_readings" not in existing_tables:
                        conn.execute(
                            """
                            CREATE TABLE IF NOT EXISTS meter_readings (
                                id INTEGER PRIMARY KEY AUTOINCREMENT,
                                meter_id TEXT NOT NULL,
                                meter_name TEXT NOT NULL,
                                total_watts REAL,
                                power_factor REAL,
                                VLL_average REAL,
                                VLN_average REAL,
                                avg_ampere REAL,
                                kwh REAL,
                                dt TEXT NOT NULL,
                                created_at TEXT NOT NULL,
                                is_partial INTEGER NOT NULL DEFAULT 0,
                                missing_fields TEXT,
                                UNIQUE(meter_id, dt)
                            )
                            """
                        )
                    elif needs_readings_mig:
                        conn.execute(
                            """
                            CREATE TABLE meter_readings_v4_new (
                                id INTEGER PRIMARY KEY AUTOINCREMENT,
                                meter_id TEXT NOT NULL,
                                meter_name TEXT NOT NULL,
                                total_watts REAL,
                                power_factor REAL,
                                VLL_average REAL,
                                VLN_average REAL,
                                avg_ampere REAL,
                                kwh REAL,
                                dt TEXT NOT NULL,
                                created_at TEXT NOT NULL,
                                is_partial INTEGER NOT NULL DEFAULT 0,
                                missing_fields TEXT,
                                UNIQUE(meter_id, dt)
                            )
                            """
                        )
                        conn.execute(
                            """
                            INSERT INTO meter_readings_v4_new (
                                id, meter_id, meter_name, total_watts, power_factor,
                                VLL_average, VLN_average, avg_ampere, kwh, dt, created_at,
                                is_partial, missing_fields
                            )
                            SELECT id, meter_id, meter_name, total_watts, power_factor,
                                   VLL_average, VLN_average, avg_ampere, kwh, dt, created_at,
                                   0, NULL
                            FROM meter_readings
                            """
                        )
                        conn.execute("DROP TABLE meter_readings")
                        conn.execute("ALTER TABLE meter_readings_v4_new RENAME TO meter_readings")

                    if "failed_records" not in existing_tables:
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
                                is_partial INTEGER NOT NULL DEFAULT 0,
                                missing_fields TEXT,
                                reason TEXT NOT NULL,
                                existing_mysql_values TEXT,
                                failed_at TEXT NOT NULL
                            )
                            """
                        )
                    elif needs_failed_mig:
                        conn.execute(
                            """
                            CREATE TABLE failed_records_v4_new (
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
                                is_partial INTEGER NOT NULL DEFAULT 0,
                                missing_fields TEXT,
                                reason TEXT NOT NULL,
                                existing_mysql_values TEXT,
                                failed_at TEXT NOT NULL
                            )
                            """
                        )
                        conn.execute(
                            """
                            INSERT INTO failed_records_v4_new (
                                id, original_id, meter_id, meter_name, total_watts, power_factor,
                                VLL_average, VLN_average, avg_ampere, kwh, dt,
                                is_partial, missing_fields, reason, existing_mysql_values, failed_at
                            )
                            SELECT id, original_id, meter_id, meter_name, total_watts, power_factor,
                                   VLL_average, VLN_average, avg_ampere, kwh, dt,
                                   0, NULL, reason, existing_mysql_values, failed_at
                            FROM failed_records
                            """
                        )
                        conn.execute("DROP TABLE failed_records")
                        conn.execute("ALTER TABLE failed_records_v4_new RENAME TO failed_records")

                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS plc_connection_events (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            event_uuid TEXT,
                            plc_identifier TEXT NOT NULL,
                            plc_name TEXT NOT NULL,
                            status TEXT NOT NULL,
                            disconnected_time TEXT NOT NULL,
                            reconnected_time TEXT,
                            disconnection_email_sent INTEGER NOT NULL DEFAULT 0,
                            reconnection_email_sent INTEGER NOT NULL DEFAULT 0,
                            mysql_synced INTEGER NOT NULL DEFAULT 0,
                            revision INTEGER NOT NULL DEFAULT 1,
                            synced_revision INTEGER NOT NULL DEFAULT 0,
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
                    if "event_uuid" not in cols:
                        conn.execute(
                            "ALTER TABLE plc_connection_events ADD COLUMN event_uuid TEXT"
                        )
                    if "revision" not in cols:
                        conn.execute(
                            "ALTER TABLE plc_connection_events ADD COLUMN revision INTEGER NOT NULL DEFAULT 1"
                        )
                    if "synced_revision" not in cols:
                        conn.execute(
                            "ALTER TABLE plc_connection_events ADD COLUMN synced_revision INTEGER NOT NULL DEFAULT 0"
                        )

                    # Backfill event_uuid for any pre-v4 rows
                    missing_uuid_rows = conn.execute(
                        "SELECT id FROM plc_connection_events WHERE event_uuid IS NULL OR event_uuid = ''"
                    ).fetchall()
                    for r in missing_uuid_rows:
                        conn.execute(
                            "UPDATE plc_connection_events SET event_uuid = ?, mysql_synced = 0 WHERE id = ?",
                            (str(uuid.uuid4()), r["id"]),
                        )
                    conn.execute(
                        "CREATE UNIQUE INDEX IF NOT EXISTS uniq_plc_event_uuid ON plc_connection_events(event_uuid)"
                    )

                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS email_outbox (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            dedup_key TEXT NOT NULL UNIQUE,
                            event_uuid TEXT,
                            kind TEXT NOT NULL,
                            subject TEXT NOT NULL,
                            html_body TEXT NOT NULL,
                            recipients TEXT NOT NULL,
                            status TEXT NOT NULL DEFAULT 'pending',
                            attempts INTEGER NOT NULL DEFAULT 0,
                            next_retry_at TEXT NOT NULL,
                            last_error TEXT,
                            created_at TEXT NOT NULL,
                            sent_at TEXT
                        )
                        """
                    )

                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS operational_alerts (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            alert_uuid TEXT NOT NULL UNIQUE,
                            alert_type INTEGER NOT NULL,
                            source TEXT NOT NULL,
                            message TEXT NOT NULL,
                            details TEXT,
                            created_at TEXT NOT NULL,
                            mysql_synced INTEGER NOT NULL DEFAULT 0
                        )
                        """
                    )
            finally:
                conn.close()

    def close(self) -> None:
        """Checkpoint WAL cleanly on shutdown."""
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            except sqlite3.Error:
                pass
            finally:
                conn.close()

    def now_str(self) -> str:
        """Return current timestamp formatted consistently in the configured timezone."""
        return datetime.now(self.tz).strftime("%Y-%m-%d %H:%M:%S")

    def save_readings(self, readings: List[Dict[str, Any]]) -> Tuple[int, int, int]:
        """Persist readings (full or partial) to SQLite in a single transaction.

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
                        missing_fields = row.get("missing_fields")
                        missing_json = (
                            json.dumps(missing_fields)
                            if isinstance(missing_fields, (list, tuple)) and missing_fields
                            else (missing_fields if isinstance(missing_fields, str) else None)
                        )
                        is_partial = int(bool(row.get("is_partial") or missing_json))
                        try:
                            conn.execute(
                                """
                                INSERT INTO meter_readings (
                                    meter_id, meter_name, total_watts, power_factor,
                                    VLL_average, VLN_average, avg_ampere, kwh, dt, created_at,
                                    is_partial, missing_fields
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                (
                                    row["meter_id"],
                                    row["meter_name"],
                                    row.get("total_watts"),
                                    row.get("power_factor"),
                                    row.get("VLL_average"),
                                    row.get("VLN_average"),
                                    row.get("avg_ampere"),
                                    row.get("kwh"),
                                    row["dt"],
                                    created_at,
                                    is_partial,
                                    missing_json,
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
                                    is_partial, missing_fields, reason, existing_mysql_values, failed_at
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                                    is_partial,
                                    missing_json,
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
                           VLL_average, VLN_average, avg_ampere, kwh, dt, created_at,
                           is_partial, missing_fields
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
        """Delete rows from meter_readings ONLY after MySQL commit & full value confirmation."""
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
        missing_fields = row.get("missing_fields")
        missing_json = (
            json.dumps(missing_fields)
            if isinstance(missing_fields, (list, tuple)) and missing_fields
            else (missing_fields if isinstance(missing_fields, str) else None)
        )
        is_partial = int(bool(row.get("is_partial") or missing_json))
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    conn.execute(
                        """
                        INSERT INTO failed_records (
                            original_id, meter_id, meter_name, total_watts, power_factor,
                            VLL_average, VLN_average, avg_ampere, kwh, dt,
                            is_partial, missing_fields, reason, existing_mysql_values, failed_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                            is_partial,
                            missing_json,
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

    def get_storage_metrics(self) -> Dict[str, Any]:
        """Return pending/failed counts, oldest backlog age, email/alert counts, and free disk space."""
        with self._lock:
            conn = self._connect()
            try:
                pending = int(conn.execute("SELECT COUNT(*) FROM meter_readings").fetchone()[0])
                failed = int(conn.execute("SELECT COUNT(*) FROM failed_records").fetchone()[0])
                oldest_row = conn.execute(
                    "SELECT created_at FROM meter_readings ORDER BY id ASC LIMIT 1"
                ).fetchone()
                pending_emails = int(
                    conn.execute("SELECT COUNT(*) FROM email_outbox WHERE status = 'pending'").fetchone()[0]
                )
                unsynced_alerts = int(
                    conn.execute("SELECT COUNT(*) FROM operational_alerts WHERE mysql_synced = 0").fetchone()[0]
                )
            finally:
                conn.close()

        oldest_at = oldest_row[0] if oldest_row else None
        backlog_age_seconds = 0.0
        if oldest_at:
            try:
                oldest_dt = datetime.strptime(oldest_at, "%Y-%m-%d %H:%M:%S").replace(tzinfo=self.tz)
                backlog_age_seconds = max(0.0, (datetime.now(self.tz) - oldest_dt).total_seconds())
            except ValueError:
                pass

        target_dir = os.path.dirname(os.path.abspath(self.db_path)) or "."
        usage = shutil.disk_usage(target_dir)
        return {
            "pending_count": pending,
            "failed_count": failed,
            "oldest_pending_at": oldest_at,
            "backlog_age_seconds": backlog_age_seconds,
            "pending_emails": pending_emails,
            "unsynced_alerts": unsynced_alerts,
            "free_disk_bytes": int(usage.free),
            "free_disk_mb": round(usage.free / (1024 * 1024), 2),
        }

    # ---- PLC connection events (UUID + revision) ----

    _PLC_EVENT_COLS = (
        "id, event_uuid, plc_identifier, plc_name, status, disconnected_time, "
        "reconnected_time, disconnection_email_sent, reconnection_email_sent, "
        "mysql_synced, revision, synced_revision, updated_at"
    )

    def get_open_plc_event(
        self, plc_identifier: str, plc_name: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """Return the latest open (disconnected) event by plc_identifier, or fallback to plc_name."""
        with self._lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    f"""
                    SELECT {self._PLC_EVENT_COLS}
                    FROM plc_connection_events
                    WHERE plc_identifier = ? AND status = 'disconnected'
                    ORDER BY id DESC
                    LIMIT 1
                    """,
                    (plc_identifier,),
                ).fetchone()
                if row is None and plc_name:
                    row = conn.execute(
                        f"""
                        SELECT {self._PLC_EVENT_COLS}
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
                            revision = revision + 1,
                            updated_at = ?
                        WHERE id = ?
                        """,
                        (plc_identifier, plc_name, now_val, event_id),
                    )
                    row = conn.execute(
                        f"SELECT {self._PLC_EVENT_COLS} FROM plc_connection_events WHERE id = ?",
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
        event_uuid: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Record a PLC disconnection event if one is not already open; return the event row."""
        now_val = self.now_str()
        disc_time = disconnected_time or now_val
        ev_uuid = event_uuid or str(uuid.uuid4())
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    existing = conn.execute(
                        f"""
                        SELECT {self._PLC_EVENT_COLS}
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
                            event_uuid, plc_identifier, plc_name, status, disconnected_time,
                            reconnected_time, disconnection_email_sent, reconnection_email_sent,
                            mysql_synced, revision, synced_revision, updated_at
                        ) VALUES (?, ?, ?, 'disconnected', ?, NULL, 0, 0, 0, 1, 0, ?)
                        """,
                        (ev_uuid, plc_identifier, plc_name, disc_time, now_val),
                    )
                    row = conn.execute(
                        f"SELECT {self._PLC_EVENT_COLS} FROM plc_connection_events WHERE id = ?",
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
                            revision = revision + 1,
                            updated_at = ?
                        WHERE id = ?
                        """,
                        (plc_identifier, plc_name, rec_time, now_val, event_id),
                    )
                    row = conn.execute(
                        f"SELECT {self._PLC_EVENT_COLS} FROM plc_connection_events WHERE id = ?",
                        (event_id,),
                    ).fetchone()
                    return dict(row) if row else None
            finally:
                conn.close()

    def mark_plc_email_sent(self, event_id: int, kind: str) -> None:
        """Mark disconnection_email_sent or reconnection_email_sent = 1 and bump revision."""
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
                        f"""
                        UPDATE plc_connection_events
                        SET {col} = 1,
                            mysql_synced = 0,
                            revision = revision + 1,
                            updated_at = ?
                        WHERE id = ?
                        """,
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
                    f"""
                    SELECT {self._PLC_EVENT_COLS}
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
        """Return plc_connection_events rows not yet synced at their current revision."""
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    f"""
                    SELECT {self._PLC_EVENT_COLS}
                    FROM plc_connection_events
                    WHERE mysql_synced = 0 OR synced_revision < revision
                    ORDER BY id ASC
                    LIMIT ?
                    """,
                    (limit,),
                ).fetchall()
                return [dict(r) for r in rows]
            finally:
                conn.close()

    def mark_plc_events_mysql_synced(self, event_revisions: List[Tuple[int, int]]) -> int:
        """Mark plc_connection_events rows synced ONLY if local revision still equals uploaded revision."""
        if not event_revisions:
            return 0
        updated = 0
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    for event_id, uploaded_rev in event_revisions:
                        cur = conn.execute(
                            """
                            UPDATE plc_connection_events
                            SET mysql_synced = 1, synced_revision = ?
                            WHERE id = ? AND revision = ?
                            """,
                            (int(uploaded_rev), int(event_id), int(uploaded_rev)),
                        )
                        updated += cur.rowcount
                return updated
            finally:
                conn.close()

    # ---- Persistent Email Outbox (2.5) ----

    def enqueue_email(
        self,
        dedup_key: str,
        event_uuid: Optional[str],
        kind: str,
        subject: str,
        html_body: str,
        recipients: str,
    ) -> Optional[int]:
        """Insert a pending email into email_outbox if dedup_key is not already present."""
        now_val = self.now_str()
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    cur = conn.execute(
                        """
                        INSERT OR IGNORE INTO email_outbox (
                            dedup_key, event_uuid, kind, subject, html_body, recipients,
                            status, attempts, next_retry_at, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, 'pending', 0, ?, ?)
                        """,
                        (dedup_key, event_uuid, kind, subject, html_body, recipients, now_val, now_val),
                    )
                    return cur.lastrowid if cur.rowcount > 0 else None
            finally:
                conn.close()

    def get_due_emails(self, limit: int = 20) -> List[Dict[str, Any]]:
        """Return pending outbox emails whose next_retry_at <= now."""
        now_val = self.now_str()
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    """
                    SELECT id, dedup_key, event_uuid, kind, subject, html_body, recipients,
                           status, attempts, next_retry_at, last_error, created_at, sent_at
                    FROM email_outbox
                    WHERE status = 'pending' AND next_retry_at <= ?
                    ORDER BY id ASC
                    LIMIT ?
                    """,
                    (now_val, limit),
                ).fetchall()
                return [dict(r) for r in rows]
            finally:
                conn.close()

    def mark_email_sent(self, outbox_id: int) -> None:
        now_val = self.now_str()
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    conn.execute(
                        """
                        UPDATE email_outbox
                        SET status = 'sent', attempts = attempts + 1, sent_at = ?, last_error = NULL
                        WHERE id = ?
                        """,
                        (now_val, outbox_id),
                    )
            finally:
                conn.close()

    def mark_email_retry(
        self, outbox_id: int, next_retry_at: str, last_error: str, dead_letter: bool = False
    ) -> None:
        new_status = "dead_letter" if dead_letter else "pending"
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    conn.execute(
                        """
                        UPDATE email_outbox
                        SET status = ?, attempts = attempts + 1, next_retry_at = ?, last_error = ?
                        WHERE id = ?
                        """,
                        (new_status, next_retry_at, str(last_error)[:500], outbox_id),
                    )
            finally:
                conn.close()

    # ---- Persistent Operational Alerts (3c) ----

    def record_operational_alert(
        self,
        alert_type: int,
        source: str,
        message: str,
        details: Optional[str] = None,
        created_at: Optional[str] = None,
    ) -> int:
        ts = created_at or self.now_str()
        alert_uuid = str(uuid.uuid4())
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    cur = conn.execute(
                        """
                        INSERT INTO operational_alerts (
                            alert_uuid, alert_type, source, message, details, created_at, mysql_synced
                        ) VALUES (?, ?, ?, ?, ?, ?, 0)
                        """,
                        (alert_uuid, int(alert_type), str(source), str(message)[:500], details, ts),
                    )
                    return int(cur.lastrowid)
            finally:
                conn.close()

    def get_unsynced_alerts(self, limit: int = 100) -> List[Dict[str, Any]]:
        with self._lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    """
                    SELECT id, alert_uuid, alert_type, source, message, details, created_at
                    FROM operational_alerts
                    WHERE mysql_synced = 0
                    ORDER BY id ASC
                    LIMIT ?
                    """,
                    (limit,),
                ).fetchall()
                return [dict(r) for r in rows]
            finally:
                conn.close()

    def mark_alerts_mysql_synced(self, alert_ids: List[int]) -> int:
        if not alert_ids:
            return 0
        placeholders = ",".join(["?"] * len(alert_ids))
        with self._lock:
            conn = self._connect()
            try:
                with conn:
                    cur = conn.execute(
                        f"UPDATE operational_alerts SET mysql_synced = 1 WHERE id IN ({placeholders})",
                        alert_ids,
                    )
                    return cur.rowcount
            finally:
                conn.close()
