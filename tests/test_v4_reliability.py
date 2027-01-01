"""Comprehensive Version 4 regression and failure-simulation tests (mocks & temp DBs only)."""

import os
import sqlite3
import sys
import threading
import time
from unittest import mock

import mysql.connector
import pytest

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from db_pool import MySQLPoolManager
from email_service import EmailAlertManager, send_email
from logger_setup import ErrorThrottler
import main
import mqtt_service
import plc
from sqlite_store import (
    SQLiteStore,
    SingleInstanceError,
    SingleInstanceLock,
    check_electrical_plausibility,
    values_match,
)
from sync_worker import SyncWorker, validate_record


def _sample_reading(meter_id="em1", dt="2027-01-01 10:00:00", kwh=1000.5):
    return {
        "meter_id": meter_id,
        "meter_name": f"Meter {meter_id}",
        "total_watts": 1500.0,
        "power_factor": 0.95,
        "VLL_average": 415.0,
        "VLN_average": 240.0,
        "avg_ampere": 2.5,
        "kwh": kwh,
        "dt": dt,
        "is_partial": 0,
        "missing_fields": None,
    }


def _mysql_cfg():
    return {
        "host": "127.0.0.1",
        "port": 3306,
        "user": "test_user",
        "password": "test_password",
        "database": "test_db",
        "table": "test_lightbridge_electric_meters",
        "alerts_table": "test_lightbridge_electric_meters_alerts",
        "plc_events_table": "test_lightbridge_plc_connection_events",
        "connect_timeout_seconds": 5,
        "read_timeout_seconds": 5,
        "write_timeout_seconds": 5,
        "pool_size": 2,
    }


# ---- 1.1 & A3: SQLite write failure, retry buffer, disk spool, no backdating ----

def test_sqlite_write_failure_preserves_dataset_and_recovers_across_restart(tmp_path):
    db_path = str(tmp_path / "meters.db")
    spool_path = f"{db_path}.spool_readings.jsonl"

    buf = main.ReadingsRetryBuffer(spool_path)
    original = [_sample_reading(meter_id="em1", dt="2027-01-01 10:00:00", kwh=12345.67)]
    buf.add_failed_batch(original)
    assert buf.pending_count() == 1
    assert os.path.isfile(spool_path)

    # Simulate process restart: new buffer loads from disk spool without re-polling PLC
    buf_restarted = main.ReadingsRetryBuffer(spool_path)
    assert buf_restarted.pending_count() == 1

    store = SQLiteStore(db_path)
    flushed = buf_restarted.flush(store)
    assert flushed == 1
    assert buf_restarted.pending_count() == 0
    assert not os.path.exists(spool_path)

    rows = store.get_pending_batch(10)
    assert len(rows) == 1
    assert rows[0]["dt"] == "2027-01-01 10:00:00"
    assert rows[0]["kwh"] == 12345.67


# ---- 1.2 & A2: MySQL post-commit full-value verification, conflict quarantine, constraint check ----

def test_mysql_post_commit_value_verification_quarantines_mismatch(tmp_path):
    store = SQLiteStore(str(tmp_path / "meters.db"))
    store.save_readings([_sample_reading(meter_id="em1", dt="2027-01-01 10:00:00", kwh=500.0)])

    class FakeCursor:
        def __init__(self, state):
            self.state = state
            self._rows = []

        def execute(self, sql, params=None):
            if "INFORMATION_SCHEMA.STATISTICS" in sql:
                if "test_lightbridge_electric_meters" in str(params):
                    self._rows = [("uniq_meter_dt", "meter_id,dt")]
                else:
                    self._rows = [("uniq_event_uuid", "event_uuid")]
            elif sql.strip().upper().startswith("SELECT METER_ID"):
                # Pre-insert: empty; Post-commit: return corrupted kwh (999.0 instead of 500.0)
                if self.state["inserted"]:
                    self._rows = [
                        ("em1", "2027-01-01 10:00:00", "Meter em1", 1500.0, 0.95, 415.0, 240.0, 2.5, 999.0)
                    ]
                else:
                    self._rows = []

        def executemany(self, sql, params_list):
            self.state["inserted"] = True

        def fetchall(self):
            return list(self._rows)

        def close(self):
            pass

    class FakeConn:
        def __init__(self, state):
            self.state = state

        def cursor(self):
            return FakeCursor(self.state)

        def commit(self):
            pass

        def rollback(self):
            pass

    state = {"inserted": False}
    worker = SyncWorker(store, _mysql_cfg(), 1800, 100, "Asia/Kolkata", ErrorThrottler(0), threading.Event())
    fake_pool = mock.MagicMock()
    fake_pool.borrow_connection.return_value.__enter__.return_value = FakeConn(state)
    worker._pool = fake_pool

    stats = worker.sync_once()
    assert stats["conflicts"] == 1
    assert stats["cleared"] == 0
    assert store.count_pending() == 0
    assert store.count_failed() == 1


def test_mysql_missing_unique_constraint_reported(tmp_path):
    store = SQLiteStore(str(tmp_path / "meters.db"))
    worker = SyncWorker(store, _mysql_cfg(), 1800, 100, "Asia/Kolkata", ErrorThrottler(0), threading.Event())

    fake_cursor = mock.MagicMock()
    fake_cursor.fetchall.side_effect = [[], []]  # No unique indexes
    fake_conn = mock.MagicMock()
    fake_conn.cursor.return_value = fake_cursor

    missing = worker.verify_mysql_constraints(fake_conn)
    assert len(missing) == 2
    assert any("uniq" in m.lower() or "unique" in m.lower() for m in missing)
    assert len(store.get_unsynced_alerts()) == 1


# ---- 1.3: Per-parameter tolerances & electrical plausibility ----

def test_kwh_material_difference_never_compares_equal():
    r1 = _sample_reading(kwh=100000.0)
    r2 = _sample_reading(kwh=100001.0)
    assert values_match(r1, r2) is False

    # 32-bit float rounding at 100,000 kWh (~0.008) still matches
    r3 = _sample_reading(kwh=100000.005)
    assert values_match(r1, r3) is True


def test_electrical_plausibility_flags_without_modifying():
    row = _sample_reading(kwh=-5.0)
    row["power_factor"] = 1.5
    row["VLL_average"] = 2000.0
    warnings = check_electrical_plausibility(row, prev_kwh=100.0)
    assert len(warnings) >= 3
    assert row["kwh"] == -5.0
    assert row["power_factor"] == 1.5


# ---- 1.4: PLC timeouts, no thread pile-up, partial batch retention, partial meter params ----

def test_plc_batch_partial_chunk_retained_and_partial_meter_saved(tmp_path):
    controllers = [
        {
            "controller_name": "CTRL-OK",
            "controller_net_id": "1.1.1.1.1.1",
            "items": [
                {
                    "id": "em1",
                    "name": "Meter 1",
                    "parameters": [
                        {"PLCVariableName": "m1Watts", "PLCVariableDataType": 1, "MQTTVariableName": "totalWatts", "columnName": "total_watts", "dbWrite": True},
                        {"PLCVariableName": "m1Kwh", "PLCVariableDataType": 1, "MQTTVariableName": "Kwh", "columnName": "kwh", "dbWrite": True},
                    ],
                },
                {
                    "id": "em2",
                    "name": "Meter 2",
                    "parameters": [
                        {"PLCVariableName": "m2Watts", "PLCVariableDataType": 1, "MQTTVariableName": "totalWatts", "columnName": "total_watts", "dbWrite": True},
                        {"PLCVariableName": "m2Kwh", "PLCVariableDataType": 1, "MQTTVariableName": "Kwh", "columnName": "kwh", "dbWrite": True},
                    ],
                },
            ],
        }
    ]

    class PartialBatchConn:
        def __init__(self, net_id, port):
            self.chunk_calls = 0

        def set_timeout(self, ms):
            pass

        def open(self):
            pass

        def read_list_by_name(self, chunk, ads_sub_commands=100):
            self.chunk_calls += 1
            if self.chunk_calls == 1:
                # Chunk 1 succeeds (em1); Chunk 2 fails
                return {"GVL.m1Watts": 1200.0, "GVL.m1Kwh": 5555.5}
            raise RuntimeError("ADS chunk 2 timeout")

        def read_by_name(self, name, dtype):
            if name == "GVL.m2Kwh":
                return 8888.8
            raise RuntimeError("m2Watts read error")

        def close(self):
            pass

    report = {}
    statuses = {}
    with mock.patch("plc.pyads.Connection", PartialBatchConn):
        db_readings, mqtt_items, failed_ctrls = plc.poll_controllers(
            controllers,
            port=851,
            poll_timeout_seconds=5.0,
            ads_batch_size=2,
            controller_statuses_out=statuses,
            acquisition_report_out=report,
        )

    assert failed_ctrls == 0
    assert statuses["1.1.1.1.1.1"] == plc.STATUS_CONNECTED_INCOMPLETE
    assert report["is_incomplete"] is True
    assert report["partial_meters"] == 1
    assert len(db_readings) == 2
    # em2 kept kwh=8888.8 even though total_watts failed
    em2 = [r for r in db_readings if r["meter_id"] == "em2"][0]
    assert em2["kwh"] == 8888.8
    assert em2["total_watts"] is None
    assert em2["is_partial"] == 1

    # Verify SQLite + validate_record accept the partial record
    store = SQLiteStore(str(tmp_path / "partial.db"))
    ins, _, _ = store.save_readings(db_readings)
    assert ins == 2
    for row in store.get_pending_batch(10):
        assert validate_record(row) is None


def test_plc_faulty_controller_timeout_does_not_block_healthy_controller():
    controllers = [
        {"controller_name": "CTRL-HANG", "controller_net_id": "1.1.1.1.1.2", "items": [{"id": "em_bad", "name": "Bad", "parameters": [{"PLCVariableName": "x", "PLCVariableDataType": 1, "MQTTVariableName": "Kwh", "columnName": "kwh", "dbWrite": True}]}]},
        {"controller_name": "CTRL-GOOD", "controller_net_id": "1.1.1.1.1.3", "items": [{"id": "em_good", "name": "Good", "parameters": [{"PLCVariableName": "y", "PLCVariableDataType": 1, "MQTTVariableName": "Kwh", "columnName": "kwh", "dbWrite": True}]}]},
    ]

    class MixedConn:
        def __init__(self, net_id, port):
            self.net_id = net_id

        def set_timeout(self, ms):
            pass

        def open(self):
            if self.net_id == "1.1.1.1.1.2":
                time.sleep(2.0)

        def read_by_name(self, name, dtype):
            return 42.0

        def close(self):
            pass

    statuses = {}
    with mock.patch("plc.pyads.Connection", MixedConn):
        db_readings, _, failed_ctrls = plc.poll_controllers(
            controllers,
            port=851,
            poll_timeout_seconds=0.3,
            cycle_timeout_seconds=0.5,
            controller_statuses_out=statuses,
        )

    assert len(db_readings) == 1
    assert db_readings[0]["meter_id"] == "em_good"
    assert statuses["1.1.1.1.1.3"] == plc.STATUS_CONNECTED
    assert statuses["1.1.1.1.1.2"] in (plc.STATUS_DISCONNECTED, plc.STATUS_NOT_POLLED_TIMEOUT)
    assert failed_ctrls == 1
    # Clean up in-flight set after test
    time.sleep(2.1)


# ---- 1.5: MySQL pool cleanup & zero-progress detection ----

def test_mysql_pool_closes_fresh_conn_on_ping_failure():
    mgr = MySQLPoolManager(_mysql_cfg())
    bad_conn = mock.MagicMock()
    bad_conn.is_connected.return_value = False
    fresh_conn = mock.MagicMock()
    fresh_conn.ping.side_effect = mysql.connector.InterfaceError("ping failed")

    fake_pool = mock.MagicMock()
    fake_pool.get_connection.return_value = fresh_conn
    with mock.patch.object(mgr, "_get_or_create_pool", return_value=fake_pool):
        with pytest.raises(mysql.connector.InterfaceError):
            mgr._ensure_alive(bad_conn)
    fresh_conn.close.assert_called()


def test_mysql_zero_progress_sync_aborts_spin_loop(tmp_path):
    store = SQLiteStore(str(tmp_path / "spin.db"))
    store.save_readings([_sample_reading()])
    worker = SyncWorker(store, _mysql_cfg(), 1800, 100, "Asia/Kolkata", ErrorThrottler(0), threading.Event())

    fake_conn = mock.MagicMock()
    worker._pool = mock.MagicMock()
    worker._pool.borrow_connection.return_value.__enter__.return_value = fake_conn
    worker._constraints_checked = True

    with mock.patch.object(worker, "_sync_batch", return_value={"inserted": 0, "already_synced": 0, "conflicts": 0, "cleared": 0}):
        stats = worker.sync_once()
    assert stats["no_progress_aborts"] == 1
    assert stats["batches"] == 1


# ---- 1.7: PLC reset NameError fixed & disabled ----

def test_plc_reset_disabled_performs_no_write():
    cfg = {"mode": "main", "plc": {"enable_reset_meter_values": True, "timezone": "Asia/Kolkata", "controller_port": 851}}
    with mock.patch("plc.write_reset_meter_values") as mock_write:
        main._handle_reset_meter_values(cfg, [{"controller_net_id": "1.1.1.1.1.1"}])
    mock_write.assert_not_called()


# ---- 2.1 & 2.2: PLC event sync race condition & UUID identification ----

def test_plc_event_revision_prevents_race_condition_and_uses_uuid(tmp_path):
    store = SQLiteStore(str(tmp_path / "events.db"))
    ev = store.record_plc_disconnect("5.1.1.1.1.1", "CTRL-1", disconnected_time="2027-01-01 10:00:00")
    assert ev["event_uuid"]
    assert ev["revision"] == 1

    # Simulate concurrent reconnect happening while rev=1 was being uploaded
    ev_reconn = store.record_plc_reconnect("5.1.1.1.1.1", "CTRL-1", reconnected_time="2027-01-01 10:10:00")
    assert ev_reconn["revision"] == 2

    # Sync worker tries to mark (id, rev=1) as synced -> must NOT mark mysql_synced=1!
    marked = store.mark_plc_events_mysql_synced([(ev["id"], 1)])
    assert marked == 0
    unsynced = store.get_unsynced_plc_events(10)
    assert len(unsynced) == 1
    assert unsynced[0]["revision"] == 2

    # Marking with current rev=2 succeeds
    marked2 = store.mark_plc_events_mysql_synced([(ev["id"], 2)])
    assert marked2 == 1
    assert store.get_unsynced_plc_events(10) == []


# ---- 2.3: PLC event persistence on SQLite failure ----

def test_plc_event_retry_buffer_keeps_disconnect_and_reconnect(tmp_path):
    spool = str(tmp_path / "events.spool.jsonl")
    buf = main.PLCEventRetryBuffer(spool)
    email_mgr = mock.MagicMock()
    tracker = main.PLCConnectionTracker(
        controllers=[{"controller_name": "CTRL-1", "controller_net_id": "5.1.1.1.1.1"}],
        sqlite_store=None,
        email_manager=email_mgr,
        failure_threshold=1,
        collection_interval_seconds=0.0,
        event_retry_buffer=buf,
    )

    # Disconnect then reconnect while SQLite is unavailable
    tracker.process_poll_results({"5.1.1.1.1.1": plc.STATUS_DISCONNECTED}, is_scheduled_cycle=True)
    tracker.process_poll_results({"5.1.1.1.1.1": plc.STATUS_CONNECTED}, is_scheduled_cycle=True)
    assert buf.pending_count() == 2

    # SQLite recovers -> both events are persisted in order
    store = SQLiteStore(str(tmp_path / "recovered.db"))
    tracker.sqlite_store = store
    tracker.flush_pending_events()
    assert buf.pending_count() == 0
    pending_emails = store.get_pending_plc_email_events()
    assert len(pending_emails) == 1
    assert pending_emails[0]["status"] == "connected"
    assert pending_emails[0]["reconnected_time"] is not None


# ---- 2.4: Connectivity classification & MQTT burst immunity ----

def test_measurement_failure_and_mqtt_bursts_do_not_trigger_disconnect(tmp_path):
    store = SQLiteStore(str(tmp_path / "tracker.db"))
    email_mgr = mock.MagicMock()
    tracker = main.PLCConnectionTracker(
        controllers=[{"controller_name": "CTRL-1", "controller_net_id": "5.1.1.1.1.1"}],
        sqlite_store=store,
        email_manager=email_mgr,
        failure_threshold=3,
        collection_interval_seconds=600.0,
    )

    # 5 measurement failures -> never disconnected
    for _ in range(5):
        tracker.process_poll_results({"5.1.1.1.1.1": plc.STATUS_CONNECTED_INCOMPLETE}, is_scheduled_cycle=True)
    assert store.get_open_plc_event("5.1.1.1.1.1") is None

    # 5 rapid MQTT-triggered polls reporting disconnected -> ignored for disconnect threshold
    for _ in range(5):
        tracker.process_poll_results({"5.1.1.1.1.1": plc.STATUS_DISCONNECTED}, is_scheduled_cycle=False)
    assert store.get_open_plc_event("5.1.1.1.1.1") is None
    email_mgr.dispatch_event.assert_not_called()


# ---- 2.5 & A11: Email outbox, exponential backoff, restart survival, test mode guard ----

def test_email_outbox_persists_retries_and_blocks_prod_in_test_mode(tmp_path):
    store = SQLiteStore(str(tmp_path / "email.db"))
    ev = store.record_plc_disconnect("5.1.1.1.1.1", "CTRL-1", disconnected_time="2027-01-01 10:00:00")

    cfg = {
        "url": "https://example.invalid/send",
        "username": "u",
        "password": "p",
        "recipients": ["prod@example.com"],
        "test_recipients": [],
        "timeout_seconds": 5,
        "max_retries": 3,
        "retry_delay_seconds": 2,
    }
    # 2.5f: Test mode must never send to production recipients
    assert send_email(cfg, "Subj", "<b>Hi</b>", mode="test") is False

    # 2.5a-e: Bounded worker + outbox retry + restart survival
    calls = []

    def flaky_sender(ecfg, subj, body, recipients=None, mode="main"):
        calls.append(subj)
        return len(calls) >= 2

    mgr = EmailAlertManager(cfg, store, sender_fn=flaky_sender, mode="main", max_queue_size=2)
    mgr.dispatch_event(ev)
    assert mgr.process_due_once() == 0  # First attempt fails, scheduled with backoff

    # Force next_retry_at to past and simulate restart with a new manager
    with store._connect() as conn:
        conn.execute("UPDATE email_outbox SET next_retry_at = '2020-01-01 00:00:00'")
    mgr2 = EmailAlertManager(cfg, store, sender_fn=flaky_sender, mode="main")
    assert mgr2.process_due_once() == 1
    assert len(calls) == 2


# ---- 3a & 3b: MQTT stale snapshot drop & test mode read-only ----

def test_mqtt_stale_snapshot_dropped_and_test_read_allowed():
    mqtt_service._mode = "test"
    mqtt_service._ask_topic = "test/lightbridgeElectricMeters-ask"
    mqtt_service._allow_read_requests = True
    import gvl
    gvl.sendMqttData = False
    mqtt_service.handle_message("test/lightbridgeElectricMeters-ask", "send-data")
    assert gvl.sendMqttData is True
    gvl.sendMqttData = False

    # Stale queued snapshot (> 60s old) is dropped on flush
    mqtt_service._publish_queue.clear()
    mqtt_service._connected = False
    mqtt_service.publish("test/lightbridgeElectricMeters", '{"stale":1}', snapshot_ts=time.monotonic() - 120.0)
    assert len(mqtt_service._publish_queue) == 1

    mqtt_service._connected = True
    with mock.patch.object(mqtt_service, "mqttc") as mock_client:
        mqtt_service._flush_queue()
        mock_client.publish.assert_not_called()
    mqtt_service._connected = False


# ---- 3d, 3e, A1, A4: Storage metrics, SQLite durability, pre-migration backup, single instance ----

def test_sqlite_durability_backup_metrics_and_single_instance(tmp_path):
    db_file = tmp_path / "v3.db"
    # Create a v3-style DB with NOT NULL columns and a pending row
    conn = sqlite3.connect(str(db_file))
    conn.execute(
        """
        CREATE TABLE meter_readings (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            meter_id TEXT NOT NULL, meter_name TEXT NOT NULL,
            total_watts REAL NOT NULL, power_factor REAL NOT NULL,
            VLL_average REAL NOT NULL, VLN_average REAL NOT NULL,
            avg_ampere REAL NOT NULL, kwh REAL NOT NULL,
            dt TEXT NOT NULL, created_at TEXT NOT NULL,
            UNIQUE(meter_id, dt)
        )
        """
    )
    conn.execute(
        "INSERT INTO meter_readings (meter_id, meter_name, total_watts, power_factor, VLL_average, VLN_average, avg_ampere, kwh, dt, created_at) "
        "VALUES ('em1', 'M1', 100, 0.9, 400, 230, 1.5, 500, '2027-01-01 10:00:00', '2027-01-01 10:00:00')"
    )
    conn.commit()
    conn.close()

    store = SQLiteStore(str(db_file))
    # A1: Pre-migration backup created & data preserved
    backups = list(tmp_path.glob("v3.db.pre_v4_*.bak"))
    assert len(backups) == 1
    assert store.count_pending() == 1

    # 3e: WAL + synchronous=FULL (2)
    with store._connect() as c:
        jm = c.execute("PRAGMA journal_mode;").fetchone()[0]
        sync_mode = c.execute("PRAGMA synchronous;").fetchone()[0]
    assert str(jm).lower() == "wal"
    assert int(sync_mode) == 2

    # 3d: Storage metrics
    metrics = store.get_storage_metrics()
    assert metrics["pending_count"] == 1
    assert metrics["free_disk_mb"] > 0

    # A4: Single instance lock
    lock1 = SingleInstanceLock(str(db_file))
    lock2 = SingleInstanceLock(str(db_file))
    lock1.acquire()
    try:
        with pytest.raises(SingleInstanceError):
            lock2.acquire()
    finally:
        lock1.release()


# ---- Part A: PLC Email Alert Rules Tests ----

def _email_cfg():
    return {
        "url": "https://example.invalid/send",
        "username": "u",
        "password": "p",
        "recipients": ["ops@example.com"],
        "test_recipients": [],
        "timeout_seconds": 5,
        "max_retries": 3,
        "retry_delay_seconds": 1,
    }


def test_one_disconnect_one_reconnect_and_no_repeats(tmp_path):
    store = SQLiteStore(str(tmp_path / "alerts1.db"))
    sent = []

    def fake_sender(cfg, subj, body, recipients=None, mode="main"):
        sent.append(subj)
        return True

    mgr = EmailAlertManager(_email_cfg(), store, sender_fn=fake_sender, mode="main")
    tracker = main.PLCConnectionTracker(
        controllers=[{"controller_name": "PLC-1", "controller_net_id": "5.1.1.1.1.1"}],
        sqlite_store=store,
        email_manager=mgr,
        failure_threshold=2,
        disconnect_confirm_seconds=0.0,
    )

    # Normal startup when connected and no open outage -> 0 emails
    tracker.reconcile_startup({"5.1.1.1.1.1": True})
    mgr.process_due_once()
    assert len(sent) == 0

    # Connected -> Disconnected (threshold=2) -> exactly 1 disconnect email
    tracker.process_poll_results({"5.1.1.1.1.1": plc.STATUS_DISCONNECTED}, is_scheduled_cycle=True)
    tracker.process_poll_results({"5.1.1.1.1.1": plc.STATUS_DISCONNECTED}, is_scheduled_cycle=True)
    mgr.process_due_once()
    assert len(sent) == 1
    assert "Disconnected" in sent[0]

    # Staying disconnected for 5 more cycles -> 0 repeat emails
    for _ in range(5):
        tracker.process_poll_results({"5.1.1.1.1.1": plc.STATUS_DISCONNECTED}, is_scheduled_cycle=True)
        mgr.process_due_once()
    assert len(sent) == 1

    # Disconnected -> Connected -> exactly 1 reconnect email
    tracker.process_poll_results({"5.1.1.1.1.1": plc.STATUS_CONNECTED}, is_scheduled_cycle=True)
    mgr.process_due_once()
    assert len(sent) == 2
    assert "Reconnected" in sent[1]


def test_restart_during_outage_does_not_resend_disconnect_email(tmp_path):
    db_path = str(tmp_path / "alerts_restart.db")
    store1 = SQLiteStore(db_path)
    sent = []

    def fake_sender(cfg, subj, body, recipients=None, mode="main"):
        sent.append(subj)
        return True

    mgr1 = EmailAlertManager(_email_cfg(), store1, sender_fn=fake_sender, mode="main")
    tracker1 = main.PLCConnectionTracker(
        controllers=[{"controller_name": "PLC-1", "controller_net_id": "5.1.1.1.1.1"}],
        sqlite_store=store1,
        email_manager=mgr1,
        failure_threshold=1,
        disconnect_confirm_seconds=0.0,
    )
    tracker1.process_poll_results({"5.1.1.1.1.1": plc.STATUS_DISCONNECTED}, is_scheduled_cycle=True)
    mgr1.process_due_once()
    assert len(sent) == 1

    # Simulate app restart while PLC is still disconnected
    store2 = SQLiteStore(db_path)
    mgr2 = EmailAlertManager(_email_cfg(), store2, sender_fn=fake_sender, mode="main")
    tracker2 = main.PLCConnectionTracker(
        controllers=[{"controller_name": "PLC-1", "controller_net_id": "5.1.1.1.1.1"}],
        sqlite_store=store2,
        email_manager=mgr2,
        failure_threshold=1,
        disconnect_confirm_seconds=0.0,
    )
    tracker2.reconcile_startup({"5.1.1.1.1.1": False})
    mgr2.process_due_once()
    assert len(sent) == 1


def test_short_network_flicker_sends_no_email(tmp_path):
    store = SQLiteStore(str(tmp_path / "flicker.db"))
    sent = []

    def fake_sender(cfg, subj, body, recipients=None, mode="main"):
        sent.append(subj)
        return True

    mgr = EmailAlertManager(_email_cfg(), store, sender_fn=fake_sender, mode="main")
    tracker = main.PLCConnectionTracker(
        controllers=[{"controller_name": "PLC-1", "controller_net_id": "5.1.1.1.1.1"}],
        sqlite_store=store,
        email_manager=mgr,
        failure_threshold=3,
        disconnect_confirm_seconds=300.0,
    )

    # 2 failures (below threshold & confirm time), then recovers
    tracker.process_poll_results({"5.1.1.1.1.1": plc.STATUS_DISCONNECTED}, is_scheduled_cycle=True)
    tracker.process_poll_results({"5.1.1.1.1.1": plc.STATUS_DISCONNECTED}, is_scheduled_cycle=True)
    tracker.process_poll_results({"5.1.1.1.1.1": plc.STATUS_CONNECTED}, is_scheduled_cycle=True)
    mgr.process_due_once()
    assert len(sent) == 0


def test_email_api_failure_marks_sent_only_on_success(tmp_path):
    store = SQLiteStore(str(tmp_path / "api_fail.db"))
    ev = store.record_plc_disconnect("5.1.1.1.1.1", "PLC-1", disconnected_time="2027-01-01 10:00:00")

    bad_resp = mock.MagicMock(status_code=500)
    ok_resp = mock.MagicMock(status_code=200)
    ok_resp.json.return_value = {"success": True}

    mgr = EmailAlertManager(_email_cfg(), store, mode="main")
    mgr.dispatch_event(ev)

    with mock.patch("email_service.requests.post", return_value=bad_resp):
        assert mgr.process_due_once() == 0
    assert store.get_pending_plc_email_events()[0]["disconnection_email_sent"] == 0

    with store._connect() as conn:
        conn.execute("UPDATE email_outbox SET next_retry_at = '2020-01-01 00:00:00'")

    with mock.patch("email_service.requests.post", return_value=ok_resp):
        assert mgr.process_due_once() == 1
    assert store.get_pending_plc_email_events() == []


def test_two_plcs_at_once_independent_alerts(tmp_path):
    store = SQLiteStore(str(tmp_path / "two_plcs.db"))
    sent = []

    def fake_sender(cfg, subj, body, recipients=None, mode="main"):
        sent.append(subj)
        return True

    mgr = EmailAlertManager(_email_cfg(), store, sender_fn=fake_sender, mode="main")
    tracker = main.PLCConnectionTracker(
        controllers=[
            {"controller_name": "PLC-A", "controller_net_id": "5.1.1.1.1.1"},
            {"controller_name": "PLC-B", "controller_net_id": "5.1.1.1.1.2"},
        ],
        sqlite_store=store,
        email_manager=mgr,
        failure_threshold=1,
        disconnect_confirm_seconds=0.0,
    )

    # Only PLC-A disconnects; PLC-B stays connected
    tracker.process_poll_results(
        {"5.1.1.1.1.1": plc.STATUS_DISCONNECTED, "5.1.1.1.1.2": plc.STATUS_CONNECTED},
        is_scheduled_cycle=True,
    )
    mgr.process_due_once()
    assert len(sent) == 1
    assert "PLC-A" in sent[0]

    # Now PLC-B disconnects while PLC-A reconnects
    tracker.process_poll_results(
        {"5.1.1.1.1.1": plc.STATUS_CONNECTED, "5.1.1.1.1.2": plc.STATUS_DISCONNECTED},
        is_scheduled_cycle=True,
    )
    mgr.process_due_once()
    assert len(sent) == 3
    assert any("PLC-A" in s and "Reconnected" in s for s in sent)
    assert any("PLC-B" in s and "Disconnected" in s for s in sent)


def test_record_alert_is_non_blocking_when_mysql_hangs(tmp_path):
    store = SQLiteStore(str(tmp_path / "alerts_nonblock.db"))
    worker = SyncWorker(store, _mysql_cfg(), 1800, 100, "Asia/Kolkata", ErrorThrottler(0), threading.Event())

    def slow_borrow():
        time.sleep(2.0)
        raise RuntimeError("MySQL timeout")

    worker._pool = mock.MagicMock()
    worker._pool.borrow_connection.side_effect = slow_borrow

    t0 = time.monotonic()
    persisted = worker.record_alert(1, "Test outage alert", source="test")
    elapsed = time.monotonic() - t0
    assert persisted is True
    assert elapsed < 0.5
    assert len(store.get_unsynced_alerts(10)) == 1


def test_mqtt_consume_send_request_and_reconnect_loop_health():
    mqtt_service._mode = "main"
    mqtt_service._ask_topic = "lightbridgeElectricMeters-ask"
    mqtt_service._allow_read_requests = True
    mqtt_service.consume_send_request()

    mqtt_service.handle_message("lightbridgeElectricMeters-ask", "send-data")
    assert mqtt_service.consume_send_request() is True
    assert mqtt_service.consume_send_request() is False

    # A5: Reconnect loop detection (>= 5 connects in 60s)
    mqtt_service._reconnect_timestamps.clear()
    mqtt_service._connected = True
    now = time.monotonic()
    for _ in range(5):
        mqtt_service._reconnect_timestamps.append(now)
    assert mqtt_service.check_health(ErrorThrottler(0)) is False
    mqtt_service._reconnect_timestamps.clear()
    mqtt_service._connected = False


def test_email_outbox_never_permanently_dead_letters_after_many_failures(tmp_path):
    store = SQLiteStore(str(tmp_path / "outbox_persist.db"))
    ev = store.record_plc_disconnect("5.1.1.1.1.1", "PLC-1", disconnected_time="2027-01-01 10:00:00")
    cfg = {**_email_cfg(), "max_retries": 1}
    mgr = EmailAlertManager(cfg, store, sender_fn=lambda *a, **kw: False, mode="main")
    mgr.dispatch_event(ev)

    for _ in range(10):
        with store._connect() as conn:
            conn.execute("UPDATE email_outbox SET next_retry_at = '2020-01-01 00:00:00'")
        assert mgr.process_due_once() == 0

    with store._connect() as conn:
        status = conn.execute("SELECT status FROM email_outbox").fetchone()[0]
    assert status == "pending"


