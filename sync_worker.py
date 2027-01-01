"""Background MySQL sync worker: SQLite -> MySQL with full value verification, UUIDs, and progress checks."""

from datetime import datetime, timedelta
import logging
import math
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import mysql.connector

from db_pool import get_mysql_pool
from logger_setup import ErrorThrottler
from sqlite_store import FLOAT_FIELDS, SQLiteStore, explain_value_mismatches, values_match

logger = logging.getLogger(__name__)


def validate_record(row: Dict[str, Any]) -> Optional[str]:
    """Return None if row is valid for MySQL insertion, or a reason string if invalid.

    Supports partial meter readings (1.4d): allows None on failed parameters as long as
    at least one measurement parameter is present and finite.
    """
    meter_id = row.get("meter_id")
    meter_name = row.get("meter_name")
    dt_val = row.get("dt")

    if not isinstance(meter_id, str) or not meter_id.strip():
        return "Invalid or empty meter_id"
    if not isinstance(meter_name, str) or not meter_name.strip():
        return "Invalid or empty meter_name"
    if not isinstance(dt_val, str):
        return "Invalid dt type"
    try:
        datetime.strptime(dt_val, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return f"Invalid dt format: {dt_val!r}"

    present_count = 0
    for field in FLOAT_FIELDS:
        val = row.get(field)
        if val is None:
            continue
        if isinstance(val, bool):
            return f"Invalid bool for {field}: {val!r}"
        try:
            fval = float(val)
        except (TypeError, ValueError):
            return f"Non-numeric {field}: {val!r}"
        if not math.isfinite(fval):
            return f"Non-finite {field}: {val!r}"
        present_count += 1

    if present_count == 0:
        return "All measurement fields are missing/None"

    return None


def _to_float_or_none(val: Any) -> Optional[float]:
    return None if val is None else float(val)


class SyncWorker:
    """Runs in a single background thread to sync pending SQLite rows, events, and alerts to MySQL."""

    def __init__(
        self,
        sqlite_store: SQLiteStore,
        mysql_cfg: Dict[str, Any],
        sync_interval_seconds: float,
        batch_size: int,
        timezone_name: str,
        throttler: ErrorThrottler,
        stop_event: threading.Event,
        batch_pause_seconds: float = 0.5,
        max_batches_per_cycle: int = 50,
        startup_sync_delay_seconds: float = 5.0,
    ):
        self.sqlite_store = sqlite_store
        self.mysql_cfg = mysql_cfg
        self.sync_interval_seconds = float(sync_interval_seconds)
        self.batch_size = int(batch_size)
        self.batch_pause_seconds = float(batch_pause_seconds)
        self.max_batches_per_cycle = int(max_batches_per_cycle)
        self.startup_sync_delay_seconds = float(startup_sync_delay_seconds)
        self.tz = ZoneInfo(timezone_name)
        self.throttler = throttler
        self.stop_event = stop_event
        self._worker_stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._sync_lock = threading.Lock()
        self._plc_events_lock = threading.Lock()
        self._pool = get_mysql_pool(mysql_cfg)
        self._last_heartbeat_mono = time.monotonic()
        self._constraints_checked = False

    def start(self) -> None:
        self._last_heartbeat_mono = time.monotonic()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="mysql-sync-worker",
            daemon=True,
        )
        self._thread.start()
        next_dt = (datetime.now(self.tz) + timedelta(seconds=self.sync_interval_seconds)).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        logger.info(
            "SQLite -> MySQL sync scheduled every %sm (%ss) | table=%s | next_sync=%s",
            int(self.sync_interval_seconds // 60),
            int(self.sync_interval_seconds),
            self.mysql_cfg["table"],
            next_dt,
            extra={"terminal": True},
        )

    def is_alive(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def is_healthy(self) -> bool:
        if not self.is_alive():
            return False
        max_stale = max(300.0, self.sync_interval_seconds * 2.0 + 120.0)
        return (time.monotonic() - self._last_heartbeat_mono) <= max_stale

    def stop(self) -> None:
        self._worker_stop.set()

    def _is_stopped(self) -> bool:
        return self.stop_event.is_set() or self._worker_stop.is_set()

    def join(self, timeout: float = 10.0) -> None:
        self._worker_stop.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=timeout)

    def record_alert(
        self, alert_type: int, message: str, source: str = "app", details: Optional[str] = None
    ) -> bool:
        """Persist operational alert to SQLite immediately and trigger non-blocking MySQL sync."""
        persisted = False
        try:
            self.sqlite_store.record_operational_alert(alert_type, source, message, details=details)
            persisted = True
        except Exception as exc:
            logger.error("Failed to persist operational alert to SQLite: %s", exc)
        threading.Thread(
            target=self.sync_alerts,
            name="mysql-alert-sync",
            daemon=True,
        ).start()
        return persisted

    def sync_alerts(self) -> int:
        """Sync unsynced local operational_alerts to MySQL alerts_table."""
        alerts_table = self.mysql_cfg.get("alerts_table")
        if not alerts_table:
            return 0
        try:
            alerts = self.sqlite_store.get_unsynced_alerts(limit=100)
        except Exception as exc:
            logger.warning("Failed to read unsynced alerts from SQLite: %s", exc, extra={"file_only": True})
            return 0
        if not alerts:
            return 0

        try:
            with self._pool.borrow_connection() as conn:
                cursor = conn.cursor()
                try:
                    if alerts_table == self.mysql_cfg["table"]:
                        sql = (
                            f"INSERT INTO {alerts_table} "
                            "(record_type, dt, alert_type, alert_message, alert_ack, updated_at) "
                            "VALUES (%s, %s, %s, %s, %s, %s)"
                        )
                        params = [
                            ("alert", a["created_at"], int(a["alert_type"]), str(a["message"])[:300], 0, a["created_at"])
                            for a in alerts
                        ]
                    else:
                        sql = f"INSERT INTO {alerts_table} (dt, type, message, ack) VALUES (%s, %s, %s, %s)"
                        params = [
                            (a["created_at"], int(a["alert_type"]), str(a["message"])[:300], 0)
                            for a in alerts
                        ]
                    cursor.executemany(sql, params)
                    conn.commit()
                finally:
                    cursor.close()
            self.sqlite_store.mark_alerts_mysql_synced([int(a["id"]) for a in alerts])
            return len(alerts)
        except Exception as exc:
            logger.warning("Failed to sync operational alerts to %s: %s", alerts_table, exc, extra={"file_only": True})
            return 0

    def verify_mysql_constraints(self, conn: Any) -> List[str]:
        """Verify required MySQL uniqueness constraints exist (1.2d); return list of missing ones."""
        missing: List[str] = []
        db_name = self.mysql_cfg["database"]
        readings_table = self.mysql_cfg["table"]
        events_table = self.mysql_cfg.get("plc_events_table")
        cursor = conn.cursor()
        try:
            cursor.execute(
                """
                SELECT INDEX_NAME, GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) AS cols
                FROM INFORMATION_SCHEMA.STATISTICS
                WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s AND NON_UNIQUE = 0
                GROUP BY INDEX_NAME
                """,
                (db_name, readings_table),
            )
            unique_cols = {str(r[1]).lower() for r in cursor.fetchall()}
            if "meter_id,dt" not in unique_cols:
                missing.append(f"{readings_table}: missing UNIQUE(meter_id, dt)")

            if events_table and events_table != readings_table:
                cursor.execute(
                    """
                    SELECT INDEX_NAME, GROUP_CONCAT(COLUMN_NAME ORDER BY SEQ_IN_INDEX) AS cols
                    FROM INFORMATION_SCHEMA.STATISTICS
                    WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s AND NON_UNIQUE = 0
                    GROUP BY INDEX_NAME
                    """,
                    (db_name, events_table),
                )
                ev_unique = {str(r[1]).lower() for r in cursor.fetchall()}
                if "event_uuid" not in ev_unique:
                    missing.append(f"{events_table}: missing UNIQUE(event_uuid)")
        except Exception as exc:
            logger.warning("Could not verify MySQL uniqueness constraints: %s", exc, extra={"file_only": True})
        finally:
            cursor.close()

        if missing:
            msg = "Missing MySQL uniqueness constraints: " + "; ".join(missing)
            logger.error(msg)
            try:
                self.sqlite_store.record_operational_alert(1, "mysql_schema", msg)
            except Exception:
                pass
        return missing

    def _sync_plc_events_on_conn(self, conn: Any) -> int:
        """Upsert unsynced SQLite PLC events to MySQL by event_uuid with revision-safe marking (2.1, 2.2, 3f)."""
        table = self.mysql_cfg.get("plc_events_table")
        if not table:
            return 0
        events = self.sqlite_store.get_unsynced_plc_events(limit=100)
        if not events:
            return 0

        uploaded_revs: List[Tuple[int, int]] = [
            (int(ev["id"]), int(ev.get("revision") or 1)) for ev in events
        ]

        cursor = conn.cursor()
        try:
            if table == self.mysql_cfg["table"]:
                for ev in events:
                    plc_id = str(ev["plc_identifier"])
                    plc_name = str(ev["plc_name"])
                    status = str(ev["status"])
                    disc_time = ev["disconnected_time"]
                    reconn_time = ev.get("reconnected_time")
                    disc_email = int(ev.get("disconnection_email_sent") or 0)
                    reconn_email = int(ev.get("reconnection_email_sent") or 0)
                    updated_at = ev["updated_at"]

                    cursor.execute(
                        f"SELECT id FROM {table} "
                        "WHERE record_type = 'plc_event' AND plc_identifier = %s AND disconnected_time = %s "
                        "LIMIT 1",
                        (plc_id, disc_time),
                    )
                    existing_row = cursor.fetchone()
                    if existing_row:
                        cursor.execute(
                            f"UPDATE {table} SET "
                            "plc_name = %s, plc_status = %s, reconnected_time = %s, "
                            "disconnection_email_sent = %s, reconnection_email_sent = %s, updated_at = %s "
                            "WHERE id = %s",
                            (plc_name, status, reconn_time, disc_email, reconn_email, updated_at, existing_row[0]),
                        )
                    else:
                        cursor.execute(
                            f"INSERT INTO {table} ("
                            "record_type, plc_identifier, plc_name, plc_status, "
                            "disconnected_time, reconnected_time, "
                            "disconnection_email_sent, reconnection_email_sent, updated_at"
                            ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                            (
                                "plc_event",
                                plc_id,
                                plc_name,
                                status,
                                disc_time,
                                reconn_time,
                                disc_email,
                                reconn_email,
                                updated_at,
                            ),
                        )
                conn.commit()
            else:
                # 3f: No CREATE TABLE IF NOT EXISTS at runtime; tables are provisioned via setup_mysql.sql
                upsert_sql = f"""
                    INSERT INTO {table} (
                        event_uuid, sqlite_event_id, plc_identifier, plc_name, status,
                        disconnected_time, reconnected_time,
                        disconnection_email_sent, reconnection_email_sent, revision, updated_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                        plc_identifier = VALUES(plc_identifier),
                        plc_name = VALUES(plc_name),
                        status = VALUES(status),
                        reconnected_time = VALUES(reconnected_time),
                        disconnection_email_sent = VALUES(disconnection_email_sent),
                        reconnection_email_sent = VALUES(reconnection_email_sent),
                        revision = GREATEST(revision, VALUES(revision)),
                        updated_at = VALUES(updated_at)
                """
                params = [
                    (
                        str(ev["event_uuid"]),
                        int(ev["id"]),
                        str(ev["plc_identifier"]),
                        str(ev["plc_name"]),
                        str(ev["status"]),
                        ev["disconnected_time"],
                        ev.get("reconnected_time"),
                        int(ev.get("disconnection_email_sent") or 0),
                        int(ev.get("reconnection_email_sent") or 0),
                        int(ev.get("revision") or 1),
                        ev["updated_at"],
                    )
                    for ev in events
                ]
                cursor.executemany(upsert_sql, params)
                conn.commit()

            marked = self.sqlite_store.mark_plc_events_mysql_synced(uploaded_revs)
            logger.info(
                "Synced %d PLC connection event(s) to MySQL table %s (marked=%d)",
                len(uploaded_revs),
                table,
                marked,
                extra={"file_only": True},
            )
            return len(uploaded_revs)
        finally:
            cursor.close()

    def sync_plc_events(self) -> int:
        """Sync unsynced PLC connection events to MySQL without crashing on failure."""
        if not self.mysql_cfg.get("plc_events_table"):
            return 0
        if not self._plc_events_lock.acquire(blocking=False):
            return 0
        try:
            with self._pool.borrow_connection() as conn:
                return self._sync_plc_events_on_conn(conn)
        except Exception as exc:
            logger.warning("Failed to sync PLC connection events to MySQL: %s", exc, extra={"file_only": True})
            return 0
        finally:
            self._plc_events_lock.release()

    def sync_plc_events_async(self) -> None:
        """Trigger non-blocking background sync of PLC connection events to MySQL."""
        threading.Thread(
            target=self.sync_plc_events,
            name="mysql-plc-events-sync",
            daemon=True,
        ).start()

    def _run_loop(self) -> None:
        if not self.stop_event.wait(timeout=self.startup_sync_delay_seconds):
            self._last_heartbeat_mono = time.monotonic()
            if (
                self.sqlite_store.count_pending() > 0
                or self.sqlite_store.get_unsynced_plc_events(limit=1)
                or self.sqlite_store.get_unsynced_alerts(limit=1)
            ):
                logger.info("Running startup MySQL sync for pending backlog...", extra={"file_only": True})
                try:
                    self.sync_once()
                except Exception as exc:
                    self.throttler.log_error(logger, "sync_unexpected", f"Unexpected startup sync error: {exc}")

        while not self._is_stopped():
            self._last_heartbeat_mono = time.monotonic()
            if self.stop_event.wait(timeout=self.sync_interval_seconds) or self._worker_stop.is_set():
                break
            self._last_heartbeat_mono = time.monotonic()
            try:
                self.sync_once()
            except Exception as exc:
                self.throttler.log_error(logger, "sync_unexpected", f"Unexpected sync worker error: {exc}")
            self._last_heartbeat_mono = time.monotonic()

    def sync_once(self) -> Dict[str, int]:
        """Sync pending batches from SQLite to MySQL with full post-commit verification and progress detection."""
        stats = {
            "inserted": 0,
            "already_synced": 0,
            "conflicts": 0,
            "invalid": 0,
            "cleared": 0,
            "connection_errors": 0,
            "batches": 0,
            "no_progress_aborts": 0,
        }
        if not self._sync_lock.acquire(blocking=False):
            logger.warning("Sync already in progress; skipping overlapping sync trigger", extra={"file_only": True})
            return stats

        try:
            batches_processed = 0
            reconnected_once = False

            def _next_valid_batch() -> Optional[List[Dict[str, Any]]]:
                while not self.stop_event.is_set() and batches_processed < self.max_batches_per_cycle:
                    batch = self.sqlite_store.get_pending_batch(limit=self.batch_size)
                    if not batch:
                        return None
                    valid_rows: List[Dict[str, Any]] = []
                    for row in batch:
                        reason = validate_record(row)
                        if reason:
                            logger.warning(
                                "Moving invalid record id=%s (meter=%s, dt=%s) to failed_records: %s",
                                row.get("id"),
                                row.get("meter_id"),
                                row.get("dt"),
                                reason,
                            )
                            self.sqlite_store.move_to_failed(row, reason)
                            stats["invalid"] += 1
                            try:
                                self.sqlite_store.record_operational_alert(
                                    2, "sync_validation", f"Invalid reading ({row.get('meter_id')}): {reason}"
                                )
                            except Exception:
                                pass
                        else:
                            valid_rows.append(row)
                    if valid_rows:
                        return valid_rows
                return None

            pending_valid = _next_valid_batch()
            while pending_valid is not None and not self.stop_event.is_set():
                try:
                    with self._pool.borrow_connection() as conn:
                        if not self._constraints_checked:
                            self.verify_mysql_constraints(conn)
                            self._constraints_checked = True
                        self.throttler.clear(logger, "mysql_connect", "MySQL connection restored")
                        while pending_valid is not None and not self.stop_event.is_set():
                            if batches_processed > 0 and self.batch_pause_seconds > 0:
                                if self.stop_event.wait(timeout=self.batch_pause_seconds):
                                    break
                            batch_stats = self._sync_batch(conn, pending_valid)
                            for k, v in batch_stats.items():
                                stats[k] += v
                            batches_processed += 1
                            stats["batches"] += 1

                            # 1.5b: Detect zero-progress batch to prevent infinite spin
                            if batch_stats["cleared"] == 0 and batch_stats["conflicts"] == 0:
                                stats["no_progress_aborts"] += 1
                                msg = "MySQL sync batch made zero progress; aborting cycle"
                                logger.error(msg)
                                try:
                                    self.sqlite_store.record_operational_alert(1, "sync_no_progress", msg)
                                except Exception:
                                    pass
                                pending_valid = None
                                break

                            pending_valid = _next_valid_batch()
                except mysql.connector.Error as exc:
                    if batches_processed > 0 and not reconnected_once:
                        reconnected_once = True
                        logger.warning(
                            "MySQL connection dropped mid-cycle; borrowing fresh pooled connection: %s",
                            exc,
                            extra={"file_only": True},
                        )
                        continue
                    stats["connection_errors"] += 1
                    pending = self.sqlite_store.count_pending()
                    logger.exception(
                        "MySQL sync connection/query error (pending=%d): %s",
                        pending,
                        exc,
                        extra={"file_only": True},
                    )
                    reason = f"MySQL error {exc.errno}" if getattr(exc, "errno", None) else type(exc).__name__
                    self.throttler.log_error(
                        logger,
                        "mysql_connect",
                        f"MySQL sync failed: {reason} (pending={pending})",
                    )
                    break
        finally:
            self._sync_lock.release()

        self.sync_plc_events()
        self.sync_alerts()

        next_dt = (datetime.now(self.tz) + timedelta(seconds=self.sync_interval_seconds)).strftime(
            "%Y-%m-%d %H:%M:%S"
        )
        if stats["connection_errors"] == 0:
            synced = stats["inserted"] + stats["already_synced"]
            pending_remaining = self.sqlite_store.count_pending()
            logger.info(
                "SQLite -> MySQL: %d rows synced to %s (pending=%d, next=%s)",
                synced,
                self.mysql_cfg["table"],
                pending_remaining,
                next_dt,
                extra={"terminal": True},
            )
        return stats

    def _fetch_existing_map(
        self, cursor, table: str, rows: List[Dict[str, Any]]
    ) -> Dict[Tuple[str, str], Dict[str, Any]]:
        if not rows:
            return {}
        pair_placeholders = ", ".join(["(%s, %s)"] * len(rows))
        params: List[Any] = []
        for r in rows:
            params.extend([r["meter_id"], r["dt"]])
        sql = (
            f"SELECT meter_id, dt, meter_name, total_watts, power_factor, "
            f"VLL_average, VLN_average, avg_ampere, kwh "
            f"FROM {table} WHERE (meter_id, dt) IN ({pair_placeholders})"
        )
        cursor.execute(sql, params)
        existing: Dict[Tuple[str, str], Dict[str, Any]] = {}
        for rec in cursor.fetchall():
            dt_str = rec[1].strftime("%Y-%m-%d %H:%M:%S") if hasattr(rec[1], "strftime") else str(rec[1])
            key = (rec[0], dt_str)
            if key in existing:
                logger.error("Duplicate (meter_id=%s, dt=%s) rows found in MySQL table %s", rec[0], dt_str, table)
            existing[key] = {
                "meter_id": rec[0],
                "dt": dt_str,
                "meter_name": rec[2],
                "total_watts": rec[3],
                "power_factor": rec[4],
                "VLL_average": rec[5],
                "VLN_average": rec[6],
                "avg_ampere": rec[7],
                "kwh": rec[8],
            }
        return existing

    def _verify_post_commit(
        self,
        cursor: Any,
        table: str,
        rows: List[Dict[str, Any]],
        confirmed_ids: List[int],
        batch_stats: Dict[str, int],
    ) -> None:
        """1.2a / 1.2b: Verify BOTH identity and ALL measurement values after commit before deleting local rows."""
        confirmed_map = self._fetch_existing_map(cursor, table, rows)
        for r in rows:
            key = (r["meter_id"], r["dt"])
            remote = confirmed_map.get(key)
            if remote is None:
                continue
            if values_match(r, remote):
                confirmed_ids.append(r["id"])
                batch_stats["inserted"] += 1
            else:
                diff_summary = "; ".join(explain_value_mismatches(r, remote))
                logger.error(
                    "Post-commit verification mismatch for meter_id=%s dt=%s (%s); quarantining local row id=%s",
                    r["meter_id"],
                    r["dt"],
                    diff_summary,
                    r["id"],
                )
                self.sqlite_store.move_to_failed(
                    r,
                    "Post-commit verification mismatch with MySQL values",
                    existing_mysql_values=remote,
                )
                batch_stats["conflicts"] += 1
                try:
                    self.sqlite_store.record_operational_alert(
                        2,
                        "sync_verify",
                        f"Post-commit mismatch on {r['meter_id']} at {r['dt']}",
                    )
                except Exception:
                    pass

    def _sync_batch(self, conn: mysql.connector.MySQLConnection, rows: List[Dict[str, Any]]) -> Dict[str, int]:
        table = self.mysql_cfg["table"]
        batch_stats = {"inserted": 0, "already_synced": 0, "conflicts": 0, "cleared": 0}
        cursor = conn.cursor()
        try:
            existing_map = self._fetch_existing_map(cursor, table, rows)
            confirmed_ids: List[int] = []
            to_insert: List[Dict[str, Any]] = []

            for row in rows:
                key = (row["meter_id"], row["dt"])
                if key in existing_map:
                    remote = existing_map[key]
                    if values_match(row, remote):
                        confirmed_ids.append(row["id"])
                        batch_stats["already_synced"] += 1
                    else:
                        logger.error(
                            "Conflict for meter_id=%s dt=%s: MySQL values differ from SQLite; "
                            "keeping MySQL row untouched and moving local row id=%s to failed_records",
                            row["meter_id"],
                            row["dt"],
                            row["id"],
                        )
                        self.sqlite_store.move_to_failed(
                            row,
                            "Conflict with existing MySQL record (values differ)",
                            existing_mysql_values=remote,
                        )
                        batch_stats["conflicts"] += 1
                        try:
                            self.sqlite_store.record_operational_alert(
                                2,
                                "sync_conflict",
                                f"Conflict on meter {row['meter_id']} at {row['dt']}: MySQL values differ from SQLite",
                            )
                        except Exception:
                            pass
                else:
                    to_insert.append(row)

            if to_insert:
                insert_sql = (
                    f"INSERT INTO {table} "
                    "(meter_id, meter_name, total_watts, power_factor, VLL_average, VLN_average, avg_ampere, kwh, dt) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)"
                )
                values_list = [
                    (
                        r["meter_id"],
                        r["meter_name"],
                        _to_float_or_none(r.get("total_watts")),
                        _to_float_or_none(r.get("power_factor")),
                        _to_float_or_none(r.get("VLL_average")),
                        _to_float_or_none(r.get("VLN_average")),
                        _to_float_or_none(r.get("avg_ampere")),
                        _to_float_or_none(r.get("kwh")),
                        r["dt"],
                    )
                    for r in to_insert
                ]
                try:
                    cursor.executemany(insert_sql, values_list)
                    conn.commit()
                    self._verify_post_commit(cursor, table, to_insert, confirmed_ids, batch_stats)
                except mysql.connector.IntegrityError:
                    conn.rollback()
                    for r in to_insert:
                        try:
                            cursor.execute(
                                insert_sql,
                                (
                                    r["meter_id"],
                                    r["meter_name"],
                                    _to_float_or_none(r.get("total_watts")),
                                    _to_float_or_none(r.get("power_factor")),
                                    _to_float_or_none(r.get("VLL_average")),
                                    _to_float_or_none(r.get("VLN_average")),
                                    _to_float_or_none(r.get("avg_ampere")),
                                    _to_float_or_none(r.get("kwh")),
                                    r["dt"],
                                ),
                            )
                            conn.commit()
                            self._verify_post_commit(cursor, table, [r], confirmed_ids, batch_stats)
                        except mysql.connector.IntegrityError as row_exc:
                            conn.rollback()
                            existing = self._fetch_existing_map(cursor, table, [r]).get((r["meter_id"], r["dt"]))
                            if existing and values_match(r, existing):
                                confirmed_ids.append(r["id"])
                                batch_stats["already_synced"] += 1
                            elif existing:
                                self.sqlite_store.move_to_failed(
                                    r,
                                    "Conflict with existing MySQL record (values differ)",
                                    existing_mysql_values=existing,
                                )
                                batch_stats["conflicts"] += 1
                            else:
                                self.sqlite_store.move_to_failed(r, f"MySQL IntegrityError: {row_exc}")
                                batch_stats["conflicts"] += 1
                        except mysql.connector.DataError as row_exc:
                            conn.rollback()
                            self.sqlite_store.move_to_failed(r, f"MySQL DataError: {row_exc}")
                            batch_stats["conflicts"] += 1
                except mysql.connector.DataError:
                    conn.rollback()
                    for r in to_insert:
                        try:
                            cursor.execute(
                                insert_sql,
                                (
                                    r["meter_id"],
                                    r["meter_name"],
                                    _to_float_or_none(r.get("total_watts")),
                                    _to_float_or_none(r.get("power_factor")),
                                    _to_float_or_none(r.get("VLL_average")),
                                    _to_float_or_none(r.get("VLN_average")),
                                    _to_float_or_none(r.get("avg_ampere")),
                                    _to_float_or_none(r.get("kwh")),
                                    r["dt"],
                                ),
                            )
                            conn.commit()
                            self._verify_post_commit(cursor, table, [r], confirmed_ids, batch_stats)
                        except (mysql.connector.DataError, mysql.connector.IntegrityError) as row_exc:
                            conn.rollback()
                            self.sqlite_store.move_to_failed(r, f"MySQL row error: {row_exc}")
                            batch_stats["conflicts"] += 1

            if confirmed_ids:
                deleted = self.sqlite_store.delete_synced_ids(confirmed_ids)
                batch_stats["cleared"] += deleted

            return batch_stats
        finally:
            cursor.close()
