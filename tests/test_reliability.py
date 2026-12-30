"""Verification tests for Tasks 0-8: single-instance lock, non-blocking MQTT, ADS batch reads,
MySQL connection reuse/backlog rate-limiting, clock-aligned slots, and startup sync.
"""

from datetime import datetime
import json
import os
import sys
import threading
import time
import unittest.mock as mock
from zoneinfo import ZoneInfo

import mysql.connector
import pyads
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config_loader import ConfigError, load_and_validate_config
from logger_setup import ErrorThrottler
import main
import mqtt_service
import plc
from sqlite_store import SQLiteStore, SingleInstanceError, SingleInstanceLock
from sync_worker import SyncWorker


@pytest.fixture(scope="module")
def app_cfg():
    return load_and_validate_config()


def test_single_instance_lock_blocks_second_instance(tmp_path):
    db_path = str(tmp_path / "app.db")
    lock1 = SingleInstanceLock(db_path)
    lock2 = SingleInstanceLock(db_path)
    lock1.acquire()
    try:
        with pytest.raises(SingleInstanceError):
            lock2.acquire()
    finally:
        lock1.release()

    # After release, a new instance can acquire
    lock2.acquire()
    lock2.release()


def test_mqtt_bad_hostname_and_unreachable_non_blocking_bounded_queue():
    throttler = ErrorThrottler(cooldown_seconds=60)
    bad_cfg = {
        "host": "nonexistent.invalid.local",
        "server_url": "nonexistent.invalid.local",
        "port": 1883,
        "user": "u",
        "pass": "p",
        "use_tls": False,
        "ask_topic": "lightbridgeElectricMeters-ask",
        "client_id": "test_nonblocking_1",
    }
    start = time.monotonic()
    ok = mqtt_service.connect(bad_cfg, throttler=throttler)
    elapsed = time.monotonic() - start
    try:
        assert ok is True
        assert elapsed < 1.0  # connect_async must return immediately

        # Bounded queue: publishing 25 messages when disconnected must not block or exceed 20
        for i in range(25):
            res = mqtt_service.publish("lightbridgeElectricMeters", json.dumps({"seq": i}))
            assert res is False
        assert len(mqtt_service._publish_queue) == 20
    finally:
        mqtt_service.disconnect()


def test_mqtt_broker_rejects_scheme_and_port(tmp_path):
    env_file = tmp_path / ".env"
    cfg_file = tmp_path / "config.json"
    env_file.write_text(
        "\n".join(
            [
                "MYSQL_HOST=127.0.0.1",
                "MYSQL_PORT=3306",
                "MYSQL_USER=u",
                "MYSQL_PASSWORD=p",
                "MYSQL_DATABASE=db",
                "MQTT_BROKER=mqtt://broker.example.com:1883",
                "MQTT_PORT=1883",
                "MQTT_USERNAME=u",
                "MQTT_PASSWORD=p",
                "MQTT_USE_TLS=false",
                "PLC_NET_ID_ELECTRIC_PANEL_ROOM=192.168.20.55.1.1",
                "PLC_NET_ID_DOMESTIC_FLUSHING=192.168.20.60.1.1",
                "PLC_NET_ID_FIRE_PUMPS=192.168.20.56.1.1",
                "PLC_NET_ID_UB_JET_FAN=192.168.20.62.1.1",
            ]
        ),
        encoding="utf-8",
    )
    cfg_file.write_text(open("config.json", "r", encoding="utf-8").read(), encoding="utf-8")
    with pytest.raises(ConfigError, match="must be a hostname or IP only"):
        load_and_validate_config(str(env_file), str(cfg_file))


def test_plc_ads_batch_read_isolates_error_string_and_saves_healthy_meters():
    controllers = [
        {
            "controller_name": "CTRL-1",
            "controller_net_id": "192.168.20.55.1.1",
            "items": [
                {
                    "id": "em_ok",
                    "name": "Meter OK",
                    "parameters": [
                        {"PLCVariableName": "okW", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "totalWatts", "columnName": "total_watts", "dbWrite": True},
                        {"PLCVariableName": "okPF", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "powerFactor", "columnName": "power_factor", "dbWrite": True},
                        {"PLCVariableName": "okVLL", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "VLLAverage", "columnName": "VLL_average", "dbWrite": True},
                        {"PLCVariableName": "okVLN", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "VLNAverage", "columnName": "VLN_average", "dbWrite": True},
                        {"PLCVariableName": "okAmp", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "avgAmp", "columnName": "avg_ampere", "dbWrite": True},
                        {"PLCVariableName": "okKwh", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "Kwh", "columnName": "kwh", "dbWrite": True},
                    ],
                },
                {
                    "id": "em_bad",
                    "name": "Meter Bad",
                    "parameters": [
                        {"PLCVariableName": "badW", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "totalWatts", "columnName": "total_watts", "dbWrite": True},
                        {"PLCVariableName": "badPF", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "powerFactor", "columnName": "power_factor", "dbWrite": True},
                    ],
                },
            ],
        }
    ]

    fake_conn = mock.MagicMock()
    fake_conn.read_list_by_name.return_value = {
        "GVL.okW": 100.0,
        "GVL.okPF": 0.99,
        "GVL.okVLL": 415.0,
        "GVL.okVLN": 240.0,
        "GVL.okAmp": 10.0,
        "GVL.okKwh": 500.0,
        "GVL.badW": "ADSError: device timeout",  # error string instead of raising!
        "GVL.badPF": 0.95,
    }

    with mock.patch("plc.pyads.Connection", return_value=fake_conn):
        db_readings, mqtt_items, failed = plc.poll_controllers(
            controllers=controllers,
            port=851,
            poll_timeout_seconds=10.0,
            read_timeout_seconds=2.0,
            cycle_timeout_seconds=30.0,
            ads_batch_size=100,
            cycle_dt="2026-12-30 11:10:00",
        )

    assert failed == 0
    assert len(db_readings) == 1
    assert db_readings[0]["meter_id"] == "em_ok"
    assert db_readings[0]["dt"] == "2026-12-30 11:10:00"
    assert len(mqtt_items) == 2


def test_sync_worker_startup_sync_and_no_concurrent_overlap(tmp_path, app_cfg):
    db_path = str(tmp_path / "startup.db")
    store = SQLiteStore(db_path)
    mid = "test_em_startup_1"
    dt = "2026-12-30 11:10:00"

    conn = mysql.connector.connect(
        host=app_cfg["mysql"]["host"],
        port=app_cfg["mysql"]["port"],
        user=app_cfg["mysql"]["user"],
        password=app_cfg["mysql"]["password"],
        database=app_cfg["mysql"]["database"],
        connection_timeout=10,
    )
    try:
        cur = conn.cursor()
        cur.execute(f"DELETE FROM {app_cfg['mysql']['table']} WHERE meter_id = %s", (mid,))
        conn.commit()
        cur.close()
    finally:
        conn.close()

    store.save_readings(
        [
            {
                "meter_id": mid,
                "meter_name": "Startup Test",
                "total_watts": 111.0,
                "power_factor": 0.98,
                "VLL_average": 415.0,
                "VLN_average": 240.0,
                "avg_ampere": 5.0,
                "kwh": 1000.0,
                "dt": dt,
            }
        ]
    )
    assert store.count_pending() == 1

    stop_event = threading.Event()
    worker = SyncWorker(
        sqlite_store=store,
        mysql_cfg=app_cfg["mysql"],
        sync_interval_seconds=1800,
        batch_size=100,
        timezone_name="Asia/Kolkata",
        throttler=ErrorThrottler(0),
        stop_event=stop_event,
        batch_pause_seconds=0.0,
        max_batches_per_cycle=50,
        startup_sync_delay_seconds=0.1,
    )
    try:
        worker.start()
        deadline = time.monotonic() + 10.0
        while store.count_pending() > 0 and time.monotonic() < deadline:
            time.sleep(0.1)
        assert store.count_pending() == 0

        # Wait briefly for sync_once() to finish post-delete logging and release _sync_lock
        lock_deadline = time.monotonic() + 2.0
        while worker._sync_lock.locked() and time.monotonic() < lock_deadline:
            time.sleep(0.05)

        # Verify overlapping sync_once() is skipped when _sync_lock is held
        assert worker._sync_lock.acquire(blocking=False)
        try:
            overlap_stats = worker.sync_once()
            assert overlap_stats["batches"] == 0
        finally:
            worker._sync_lock.release()
    finally:
        stop_event.set()
        worker.join(timeout=5.0)
        conn = mysql.connector.connect(
            host=app_cfg["mysql"]["host"],
            port=app_cfg["mysql"]["port"],
            user=app_cfg["mysql"]["user"],
            password=app_cfg["mysql"]["password"],
            database=app_cfg["mysql"]["database"],
            connection_timeout=10,
        )
        try:
            cur = conn.cursor()
            cur.execute(f"DELETE FROM {app_cfg['mysql']['table']} WHERE meter_id = %s", (mid,))
            conn.commit()
            cur.close()
        finally:
            conn.close()


def test_clock_aligned_slots_no_drift():
    tz = ZoneInfo("Asia/Kolkata")
    assert main.next_aligned_slot(datetime(2026, 12, 30, 10, 0, 0, tzinfo=tz), 600) == datetime(2026, 12, 30, 10, 10, 0, tzinfo=tz)
    assert main.next_aligned_slot(datetime(2026, 12, 30, 10, 3, 45, tzinfo=tz), 600) == datetime(2026, 12, 30, 10, 10, 0, tzinfo=tz)
    assert main.next_aligned_slot(datetime(2026, 12, 30, 10, 10, 1, tzinfo=tz), 600) == datetime(2026, 12, 30, 10, 20, 0, tzinfo=tz)
    assert main.next_aligned_slot(datetime(2026, 12, 30, 23, 55, 0, tzinfo=tz), 600) == datetime(2026, 12, 31, 0, 0, 0, tzinfo=tz)


def test_mysql_pool_lazy_init_offline_retry_and_always_returns_connection(app_cfg):
    from db_pool import get_mysql_pool

    # 1. Lazy creation: pool is NOT created at factory call time
    bad_cfg = dict(app_cfg["mysql"])
    bad_cfg["host"] = "127.0.0.1"
    bad_cfg["port"] = 59998
    bad_cfg["connect_timeout_seconds"] = 1
    bad_cfg["pool_size"] = 1
    mgr_bad = get_mysql_pool(bad_cfg)
    assert mgr_bad.is_initialized is False

    # 2. Offline MySQL fails only when borrowed, and retries cleanly
    with pytest.raises(mysql.connector.Error):
        with mgr_bad.borrow_connection():
            pass

    # 3. Live pool with pool_size=1: borrowing, error rollback, and re-borrowing works
    live_cfg = dict(app_cfg["mysql"])
    live_cfg["pool_size"] = 1
    mgr_live = get_mysql_pool(live_cfg)
    assert mgr_live.is_initialized is False

    with mgr_live.borrow_connection() as conn:
        assert mgr_live.is_initialized is True
        cur = conn.cursor()
        cur.execute("SELECT 1")
        assert cur.fetchone()[0] == 1
        cur.close()

    # Even if caller raises inside borrow_connection, connection is rolled back and returned to pool_size=1
    with pytest.raises(RuntimeError):
        with mgr_live.borrow_connection() as conn:
            raise RuntimeError("simulated caller error")

    # Can still borrow from the pool_size=1 pool (proving it was returned!)
    with mgr_live.borrow_connection() as conn:
        cur = conn.cursor()
        cur.execute("SELECT 2")
        assert cur.fetchone()[0] == 2
        cur.close()


def test_sync_worker_reuses_one_pooled_connection_across_batches(tmp_path, app_cfg):
    db_path = str(tmp_path / "multi_batch.db")
    store = SQLiteStore(db_path)
    mids = ["test_em_pool_b1", "test_em_pool_b2", "test_em_pool_b3"]
    dt = "2026-12-30 11:20:00"

    from db_pool import get_mysql_pool

    pool = get_mysql_pool(app_cfg["mysql"])
    with pool.borrow_connection() as conn:
        cur = conn.cursor()
        cur.execute(
            f"DELETE FROM {app_cfg['mysql']['table']} WHERE meter_id IN (%s, %s, %s)",
            tuple(mids),
        )
        conn.commit()
        cur.close()

    try:
        rows = [
            {
                "meter_id": mid,
                "meter_name": f"Pool Test {mid}",
                "total_watts": 200.0 + idx,
                "power_factor": 0.97,
                "VLL_average": 415.0,
                "VLN_average": 240.0,
                "avg_ampere": 8.0,
                "kwh": 1200.0,
                "dt": dt,
            }
            for idx, mid in enumerate(mids)
        ]
        store.save_readings(rows)
        assert store.count_pending() == 3

        pool_cfg = dict(app_cfg["mysql"])
        pool_cfg["pool_size"] = 1
        worker = SyncWorker(
            sqlite_store=store,
            mysql_cfg=pool_cfg,
            sync_interval_seconds=1800,
            batch_size=2,
            timezone_name="Asia/Kolkata",
            throttler=ErrorThrottler(0),
            stop_event=threading.Event(),
            batch_pause_seconds=0.0,
            max_batches_per_cycle=10,
        )
        assert worker._pool.is_initialized is False
        stats = worker.sync_once()
        assert stats["batches"] == 2
        assert stats["inserted"] == 3
        assert stats["cleared"] == 3
        assert store.count_pending() == 0
    finally:
        with pool.borrow_connection() as conn:
            cur = conn.cursor()
            cur.execute(
                f"DELETE FROM {app_cfg['mysql']['table']} WHERE meter_id IN (%s, %s, %s)",
                tuple(mids),
            )
            conn.commit()
            cur.close()


def test_mqtt_ca_cert_validation_and_tls_setup(tmp_path):
    env_file = tmp_path / ".env"
    cfg_file = tmp_path / "config.json"
    ca_file = tmp_path / "emqx-ca.crt"
    ca_file.write_text("dummy-cert", encoding="utf-8")
    cfg_file.write_text(open("config.json", "r", encoding="utf-8").read(), encoding="utf-8")

    base_env = [
        "MYSQL_HOST=127.0.0.1",
        "MYSQL_PORT=3306",
        "MYSQL_USER=u",
        "MYSQL_PASSWORD=p",
        "MYSQL_DATABASE=db",
        "MQTT_BROKER=broker.emqx.example.com",
        "MQTT_PORT=8883",
        "MQTT_USERNAME=emqx_user",
        "MQTT_PASSWORD=emqx_pass",
        "MQTT_USE_TLS=true",
        "PLC_NET_ID_ELECTRIC_PANEL_ROOM=192.168.20.55.1.1",
        "PLC_NET_ID_DOMESTIC_FLUSHING=192.168.20.60.1.1",
        "PLC_NET_ID_FIRE_PUMPS=192.168.20.56.1.1",
        "PLC_NET_ID_UB_JET_FAN=192.168.20.62.1.1",
    ]

    # Missing CA cert path must fail validation
    env_file.write_text("\n".join(base_env + [f"MQTT_CA_CERT={tmp_path / 'missing.crt'}"]), encoding="utf-8")
    with pytest.raises(ConfigError, match="MQTT_CA_CERT file not found"):
        load_and_validate_config(str(env_file), str(cfg_file))

    # Existing CA cert path loads and is passed to tls_set
    env_file.write_text("\n".join(base_env + [f"MQTT_CA_CERT={ca_file}"]), encoding="utf-8")
    loaded = load_and_validate_config(str(env_file), str(cfg_file))
    assert loaded["mqtt"]["ca_cert"] == str(ca_file)
    assert loaded["mqtt"]["use_tls"] is True

    with mock.patch.object(mqtt_service.mqttc, "tls_set") as mock_tls, mock.patch.object(
        mqtt_service.mqttc, "connect_async"
    ), mock.patch.object(mqtt_service.mqttc, "loop_start"):
        mqtt_service._tls_configured = False
        mqtt_service._loop_started = False
        ok = mqtt_service.connect(loaded["mqtt"])
        assert ok is True
        mock_tls.assert_called_once()
        assert mock_tls.call_args.kwargs.get("ca_certs") == str(ca_file)
        mqtt_service._tls_configured = False
        mqtt_service._loop_started = False
