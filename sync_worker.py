"""Background MySQL sync worker: SQLite -> MySQL with batching, confirmation, and conflict handling."""

from datetime import datetime, timedelta
import logging
import math
import threading
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import mysql.connector

from db_pool import get_mysql_pool
from logger_setup import ErrorThrottler
from sqlite_store import FLOAT_FIELDS, SQLiteStore, values_match

logger = logging.getLogger(__name__)


def validate_record(row: Dict[str, Any]) -> Optional[str]:
    """Return None if row is valid for MySQL insertion, or a reason string if invalid."""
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

    for field in FLOAT_FIELDS:
        val = row.get(field)
        if val is None or isinstance(val, bool):
            return f"Missing or invalid {field}: {val!r}"
        try:
            fval = float(val)
        except (TypeError, ValueError):
            return f"Non-numeric {field}: {val!r}"
        if not math.isfinite(fval):
            return f"Non-finite {field}: {val!r}"

    return None


class SyncWorker:
    """Runs in a single background thread to sync pending SQLite rows to MySQL."""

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
        self._thread: Optional[threading.Thread] = None
        self._sync_lock = threading.Lock()
        self._plc_events_lock = threading.Lock()
        self._pool = get_mysql_pool(mysql_cfg)

    def start(self) -> None:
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
        logger.info(
            "MySQL sync worker started (interval=%ss, batch_size=%s, table=%s, alerts_table=%s, next_sync=%s)",
            int(self.sync_interval_seconds),
            self.batch_size,
            self.mysql_cfg["table"],
            self.mysql_cfg.get("alerts_table", "lightbridge_alerts"),
            next_dt,
            extra={"file_only": True},
        )

    def join(self, timeout: float = 10.0) -> None:
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=timeout)

    def _insert_alert_on_conn(
        self, conn: Any, alert_type: int, message: str, dt_str: Optional[str] = None
    ) -> None:
        alerts_table = self.mysql_cfg.get("alerts_table")
        if not alerts_table:
            return
        cursor = conn.cursor()
        try:
            ts = dt_str or datetime.now(self.tz).strftime("%Y-%m-%d %H:%M:%S")
            if alerts_table == self.mysql_cfg["table"]:
                sql = (
                    f"INSERT INTO {alerts_table} "
                    "(record_type, dt, alert_type, alert_message, alert_ack, updated_at) "
                    "VALUES (%s, %s, %s, %s, %s, %s)"
                )
                cursor.execute(sql, ("alert", ts, int(alert_type), str(message)[:300], 0, ts))
            else:
                sql = f"INSERT INTO {alerts_table} (dt, type, message, ack) VALUES (%s, %s, %s, %s)"
                cursor.execute(sql, (ts, int(alert_type), str(message)[:300], 0))
            conn.commit()
        finally:
            cursor.close()

    def record_alert(self, alert_type: int, message: str, dt_str: Optional[str] = None) -> bool:
        """Insert an alert row into the configured MySQL alerts table without crashing on failure."""
        alerts_table = self.mysql_cfg.get("alerts_table")
        if not alerts_table:
            return False
        try:
            with self._pool.borrow_connection() as conn:
                self._insert_alert_on_conn(conn, alert_type, message, dt_str=dt_str)
                return True
        except Exception as exc:
            logger.warning("Failed to record alert to %s: %s", alerts_table, exc, extra={"file_only": True})
            return False

    def _sync_plc_events_on_conn(self, conn: Any) -> int:
        """Create plc_events_table if needed and upsert unsynced SQLite PLC events to MySQL."""
        table = self.mysql_cfg.get("plc_events_table")
        if not table:
            return 0
        events = self.sqlite_store.get_unsynced_plc_events(limit=100)
        if not events:
            return 0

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
                cursor.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS {table} (
                        id INT AUTO_INCREMENT PRIMARY KEY,
                        sqlite_event_id INT NOT NULL,
                        plc_identifier VARCHAR(64) NOT NULL,
                        plc_name VARCHAR(128) NOT NULL,
                        status VARCHAR(32) NOT NULL,
                        disconnected_time DATETIME NOT NULL,
                        reconnected_time DATETIME NULL,
                        disconnection_email_sent TINYINT(1) NOT NULL DEFAULT 0,
                        reconnection_email_sent TINYINT(1) NOT NULL DEFAULT 0,
                        updated_at DATETIME NOT NULL,
                        UNIQUE KEY uniq_sqlite_event_id (sqlite_event_id)
                    )
                    """
                )
                upsert_sql = f"""
                    INSERT INTO {table} (
                        sqlite_event_id, plc_identifier, plc_name, status,
                        disconnected_time, reconnected_time,
                        disconnection_email_sent, reconnection_email_sent, updated_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                        plc_identifier = VALUES(plc_identifier),
                        plc_name = VALUES(plc_name),
                        status = VALUES(status),
                        reconnected_time = VALUES(reconnected_time),
                        disconnection_email_sent = VALUES(disconnection_email_sent),
                        reconnection_email_sent = VALUES(reconnection_email_sent),
                        updated_at = VALUES(updated_at)
                """
                params = [
                    (
                        int(ev["id"]),
                        str(ev["plc_identifier"]),
                        str(ev["plc_name"]),
                        str(ev["status"]),
                        ev["disconnected_time"],
                        ev.get("reconnected_time"),
                        int(ev.get("disconnection_email_sent") or 0),
                        int(ev.get("reconnection_email_sent") or 0),
                        ev["updated_at"],
                    )
                    for ev in events
                ]
                cursor.executemany(upsert_sql, params)
                conn.commit()
            synced_ids = [int(ev["id"]) for ev in events]
            self.sqlite_store.mark_plc_events_mysql_synced(synced_ids)
            logger.info(
                "Synced %d PLC connection event(s) to MySQL table %s",
                len(synced_ids),
                table,
                extra={"file_only": True},
            )
            return len(synced_ids)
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
        # Startup sync shortly after launch if not stopped
        if not self.stop_event.wait(timeout=self.startup_sync_delay_seconds):
            if self.sqlite_store.count_pending() > 0 or self.sqlite_store.get_unsynced_plc_events(limit=1):
                logger.info("Running startup MySQL sync for pending backlog...", extra={"file_only": True})
                try:
                    self.sync_once()
                except Exception as exc:
                    self.throttler.log_error(logger, "sync_unexpected", f"Unexpected startup sync error: {exc}")

        while not self.stop_event.is_set():
            # Wait for sync interval or stop signal
            if self.stop_event.wait(timeout=self.sync_interval_seconds):
                break
            try:
                self.sync_once()
            except Exception as exc:
                self.throttler.log_error(logger, "sync_unexpected", f"Unexpected sync worker error: {exc}")
            next_dt = (datetime.now(self.tz) + timedelta(seconds=self.sync_interval_seconds)).strftime(
                "%Y-%m-%d %H:%M:%S"
            )
            logger.info("Next MySQL sync scheduled at %s", next_dt, extra={"file_only": True})

    def sync_once(self) -> Dict[str, int]:
        """Sync pending batches from SQLite to MySQL using one reused connection. Returns summary counts."""
        stats = {
            "inserted": 0,
            "already_synced": 0,
            "conflicts": 0,
            "invalid": 0,
            "cleared": 0,
            "connection_errors": 0,
            "batches": 0,
        }
        if not self._sync_lock.acquire(blocking=False):
            logger.warning("Sync already in progress; skipping overlapping sync trigger", extra={"file_only": True})
            return stats

        try:
            batches_processed = 0
            reconnected_once = False
            pending_alerts: List[Tuple[int, str]] = []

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
                            pending_alerts.append((2, f"Invalid meter reading skipped ({row.get('meter_id')}): {reason}"))
                        else:
                            valid_rows.append(row)
                    if valid_rows:
                        return valid_rows
                return None

            pending_valid = _next_valid_batch()
            while pending_valid is not None and not self.stop_event.is_set():
                try:
                    with self._pool.borrow_connection() as conn:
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

        for alert_type, alert_msg in pending_alerts:
            self.record_alert(alert_type, alert_msg)

        self.sync_plc_events()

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
        if stats["connection_errors"] > 0:
            logger.info(
                "Sync cycle incomplete due to MySQL connection error (pending_remaining=%d)",
                self.sqlite_store.count_pending(),
                extra={"file_only": True},
            )
        elif any(stats[k] > 0 for k in ("inserted", "already_synced", "conflicts", "invalid", "cleared")):
            logger.info(
                "Sync cycle complete: batches=%d, inserted=%d, already_synced=%d, cleared_from_sqlite=%d, conflicts=%d, invalid=%d, pending_remaining=%d",
                stats["batches"],
                stats["inserted"],
                stats["already_synced"],
                stats["cleared"],
                stats["conflicts"],
                stats["invalid"],
                self.sqlite_store.count_pending(),
                extra={"file_only": True},
            )
        else:
            logger.info("Sync cycle complete: no pending records to sync", extra={"file_only": True})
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
            existing[(rec[0], dt_str)] = {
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
                            self._insert_alert_on_conn(
                                conn,
                                2,
                                f"Conflict on meter {row['meter_id']} at {row['dt']}: MySQL values differ from SQLite",
                            )
                        except Exception as alert_exc:
                            logger.warning("Failed to record conflict alert: %s", alert_exc, extra={"file_only": True})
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
                        float(r["total_watts"]),
                        float(r["power_factor"]),
                        float(r["VLL_average"]),
                        float(r["VLN_average"]),
                        float(r["avg_ampere"]),
                        float(r["kwh"]),
                        r["dt"],
                    )
                    for r in to_insert
                ]
                try:
                    cursor.executemany(insert_sql, values_list)
                    conn.commit()
                    # Confirm inserted rows are actually present in MySQL before deleting from SQLite
                    confirmed_map = self._fetch_existing_map(cursor, table, to_insert)
                    for r in to_insert:
                        if (r["meter_id"], r["dt"]) in confirmed_map:
                            confirmed_ids.append(r["id"])
                            batch_stats["inserted"] += 1
                except mysql.connector.IntegrityError:
                    conn.rollback()
                    # Fall back to row-by-row so one bad/conflicting row never blocks the rest
                    for r in to_insert:
                        try:
                            cursor.execute(
                                insert_sql,
                                (
                                    r["meter_id"],
                                    r["meter_name"],
                                    float(r["total_watts"]),
                                    float(r["power_factor"]),
                                    float(r["VLL_average"]),
                                    float(r["VLN_average"]),
                                    float(r["avg_ampere"]),
                                    float(r["kwh"]),
                                    r["dt"],
                                ),
                            )
                            conn.commit()
                            confirmed_map = self._fetch_existing_map(cursor, table, [r])
                            if (r["meter_id"], r["dt"]) in confirmed_map:
                                confirmed_ids.append(r["id"])
                                batch_stats["inserted"] += 1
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
                        except mysql.connector.DataError as row_exc:
                            conn.rollback()
                            self.sqlite_store.move_to_failed(r, f"MySQL DataError: {row_exc}")
                except mysql.connector.DataError:
                    conn.rollback()
                    # Row-by-row isolation for data errors (e.g., out-of-range/bad column value)
                    for r in to_insert:
                        try:
                            cursor.execute(
                                insert_sql,
                                (
                                    r["meter_id"],
                                    r["meter_name"],
                                    float(r["total_watts"]),
                                    float(r["power_factor"]),
                                    float(r["VLL_average"]),
                                    float(r["VLN_average"]),
                                    float(r["avg_ampere"]),
                                    float(r["kwh"]),
                                    r["dt"],
                                ),
                            )
                            conn.commit()
                            confirmed_map = self._fetch_existing_map(cursor, table, [r])
                            if (r["meter_id"], r["dt"]) in confirmed_map:
                                confirmed_ids.append(r["id"])
                                batch_stats["inserted"] += 1
                        except (mysql.connector.DataError, mysql.connector.IntegrityError) as row_exc:
                            conn.rollback()
                            self.sqlite_store.move_to_failed(r, f"MySQL row error: {row_exc}")

            if confirmed_ids:
                deleted = self.sqlite_store.delete_synced_ids(confirmed_ids)
                batch_stats["cleared"] += deleted

            return batch_stats
        finally:
            cursor.close()
