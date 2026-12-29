"""End-to-end and failure-mode tests against SQLite and MySQL test table."""

from datetime import datetime
import json
import math
import os
import sqlite3
import sys
import threading
import unittest.mock as mock

import mysql.connector
import pyads
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config_loader import ConfigError, load_and_validate_config
from logger_setup import ErrorThrottler
import plc
from sqlite_store import SQLiteStore
from sync_worker import SyncWorker


@pytest.fixture(scope="module")
def app_cfg():
    cfg = load_and_validate_config()
    assert cfg["mysql"]["table"] == "test_Lightbridge_electric_meters"
    assert cfg["mysql"]["alerts_table"] == "test_Lightbridge_electric_meters_alerts"
    return cfg


def _cleanup_mysql_rows(mysql_cfg, meter_ids):
    conn = mysql.connector.connect(
        host=mysql_cfg["host"],
        port=mysql_cfg["port"],
        user=mysql_cfg["user"],
        password=mysql_cfg["password"],
        database=mysql_cfg["database"],
        connection_timeout=10,
    )
    try:
        cur = conn.cursor()
        placeholders = ",".join(["%s"] * len(meter_ids))
        cur.execute(
            f"DELETE FROM {mysql_cfg['table']} WHERE meter_id IN ({placeholders})",
            meter_ids,
        )
        conn.commit()
        cur.close()
    finally:
        conn.close()


def _fetch_mysql_row(mysql_cfg, meter_id, dt):
    conn = mysql.connector.connect(
        host=mysql_cfg["host"],
        port=mysql_cfg["port"],
        user=mysql_cfg["user"],
        password=mysql_cfg["password"],
        database=mysql_cfg["database"],
        connection_timeout=10,
    )
    try:
        cur = conn.cursor(dictionary=True)
        cur.execute(
            f"SELECT * FROM {mysql_cfg['table']} WHERE meter_id = %s AND dt = %s",
            (meter_id, dt),
        )
        row = cur.fetchone()
        cur.close()
        return row
    finally:
        conn.close()


def _sample_reading(meter_id, dt="2026-12-29 10:00:00", total_watts=1234.5):
    return {
        "meter_id": meter_id,
        "meter_name": f"Test {meter_id}",
        "total_watts": total_watts,
        "power_factor": 0.98,
        "VLL_average": 415.2,
        "VLN_average": 239.7,
        "avg_ampere": 12.4,
        "kwh": 5678.9,
        "dt": dt,
    }


def test_normal_reading_sqlite_to_mysql_and_cleared(tmp_path, app_cfg):
    db_path = str(tmp_path / "normal.db")
    store = SQLiteStore(db_path)
    mid = "test_em_normal_1"
    dt = "2026-12-29 10:00:00"
    _cleanup_mysql_rows(app_cfg["mysql"], [mid])

    try:
        inserted, dups, conflicts = store.save_readings([_sample_reading(mid, dt)])
        assert (inserted, dups, conflicts) == (1, 0, 0)
        assert store.count_pending() == 1

        worker = SyncWorker(
            sqlite_store=store,
            mysql_cfg=app_cfg["mysql"],
            sync_interval_seconds=1800,
            batch_size=10,
            timezone_name="Asia/Kolkata",
            throttler=ErrorThrottler(0),
            stop_event=threading.Event(),
        )
        stats = worker.sync_once()
        assert stats["inserted"] == 1
        assert stats["cleared"] == 1
        assert store.count_pending() == 0

        remote = _fetch_mysql_row(app_cfg["mysql"], mid, dt)
        assert remote is not None
        assert math.isclose(remote["total_watts"], 1234.5, rel_tol=1e-4)
    finally:
        _cleanup_mysql_rows(app_cfg["mysql"], [mid])


def test_mysql_down_then_restored(tmp_path, app_cfg):
    db_path = str(tmp_path / "down.db")
    store = SQLiteStore(db_path)
    mid = "test_em_down_1"
    dt = "2026-12-29 10:10:00"
    _cleanup_mysql_rows(app_cfg["mysql"], [mid])

    try:
        store.save_readings([_sample_reading(mid, dt)])
        bad_mysql = dict(app_cfg["mysql"], host="invalid.localhost.test", connect_timeout_seconds=2)
        worker_down = SyncWorker(
            sqlite_store=store,
            mysql_cfg=bad_mysql,
            sync_interval_seconds=1800,
            batch_size=10,
            timezone_name="Asia/Kolkata",
            throttler=ErrorThrottler(0),
            stop_event=threading.Event(),
        )
        stats_down = worker_down.sync_once()
        assert stats_down["connection_errors"] == 1
        assert store.count_pending() == 1  # Data preserved!

        worker_up = SyncWorker(
            sqlite_store=store,
            mysql_cfg=app_cfg["mysql"],
            sync_interval_seconds=1800,
            batch_size=10,
            timezone_name="Asia/Kolkata",
            throttler=ErrorThrottler(0),
            stop_event=threading.Event(),
        )
        stats_up = worker_up.sync_once()
        assert stats_up["inserted"] == 1
        assert store.count_pending() == 0
    finally:
        _cleanup_mysql_rows(app_cfg["mysql"], [mid])


def test_restart_with_pending_data(tmp_path, app_cfg):
    db_path = str(tmp_path / "restart.db")
    mid = "test_em_restart_1"
    dt = "2026-12-29 10:20:00"
    _cleanup_mysql_rows(app_cfg["mysql"], [mid])

    try:
        store_before = SQLiteStore(db_path)
        store_before.save_readings([_sample_reading(mid, dt)])
        del store_before

        # Simulate process restart with a fresh SQLiteStore instance
        store_after = SQLiteStore(db_path)
        assert store_after.count_pending() == 1

        worker = SyncWorker(
            sqlite_store=store_after,
            mysql_cfg=app_cfg["mysql"],
            sync_interval_seconds=1800,
            batch_size=10,
            timezone_name="Asia/Kolkata",
            throttler=ErrorThrottler(0),
            stop_event=threading.Event(),
        )
        stats = worker.sync_once()
        assert stats["inserted"] == 1
        assert store_after.count_pending() == 0
    finally:
        _cleanup_mysql_rows(app_cfg["mysql"], [mid])


def test_duplicate_and_conflicting_records(tmp_path, app_cfg):
    db_path = str(tmp_path / "dup_conflict.db")
    store = SQLiteStore(db_path)
    mid = "test_em_dup_1"
    dt = "2026-12-29 10:30:00"
    _cleanup_mysql_rows(app_cfg["mysql"], [mid])

    try:
        worker = SyncWorker(
            sqlite_store=store,
            mysql_cfg=app_cfg["mysql"],
            sync_interval_seconds=1800,
            batch_size=10,
            timezone_name="Asia/Kolkata",
            throttler=ErrorThrottler(0),
            stop_event=threading.Event(),
        )

        # 1. Initial sync
        store.save_readings([_sample_reading(mid, dt, total_watts=1000.0)])
        assert worker.sync_once()["inserted"] == 1

        # 2. Identical duplicate -> treated as already_synced & cleared
        store.save_readings([_sample_reading(mid, dt, total_watts=1000.0)])
        stats_dup = worker.sync_once()
        assert stats_dup["already_synced"] == 1
        assert stats_dup["cleared"] == 1
        assert store.count_pending() == 0
        assert store.count_failed() == 0

        # 3. Conflicting record -> MySQL NOT overwritten, local moved to failed_records
        store.save_readings([_sample_reading(mid, dt, total_watts=9999.0)])
        stats_conf = worker.sync_once()
        assert stats_conf["conflicts"] == 1
        assert store.count_pending() == 0
        assert store.count_failed() == 1

        remote = _fetch_mysql_row(app_cfg["mysql"], mid, dt)
        assert math.isclose(remote["total_watts"], 1000.0, rel_tol=1e-4)
    finally:
        _cleanup_mysql_rows(app_cfg["mysql"], [mid])


def test_one_invalid_record_in_batch(tmp_path, app_cfg):
    db_path = str(tmp_path / "invalid_batch.db")
    store = SQLiteStore(db_path)
    m1, m2, m3 = "test_em_batch_1", "test_em_batch_bad", "test_em_batch_3"
    dt = "2026-12-29 10:40:00"
    _cleanup_mysql_rows(app_cfg["mysql"], [m1, m2, m3])

    try:
        r1 = _sample_reading(m1, dt)
        r2 = _sample_reading(m2, dt="not-a-valid-timestamp")
        r3 = _sample_reading(m3, dt)
        store.save_readings([r1, r2, r3])
        assert store.count_pending() == 3

        worker = SyncWorker(
            sqlite_store=store,
            mysql_cfg=app_cfg["mysql"],
            sync_interval_seconds=1800,
            batch_size=10,
            timezone_name="Asia/Kolkata",
            throttler=ErrorThrottler(0),
            stop_event=threading.Event(),
        )
        stats = worker.sync_once()
        assert stats["invalid"] == 1
        assert stats["inserted"] == 2
        assert store.count_pending() == 0
        assert store.count_failed() == 1
        assert _fetch_mysql_row(app_cfg["mysql"], m1, dt) is not None
        assert _fetch_mysql_row(app_cfg["mysql"], m3, dt) is not None
        assert _fetch_mysql_row(app_cfg["mysql"], m2, dt) is None
    finally:
        _cleanup_mysql_rows(app_cfg["mysql"], [m1, m2, m3])


def test_sqlite_write_failure_raises_and_preserves_state(tmp_path):
    db_path = str(tmp_path / "fail.db")
    store = SQLiteStore(db_path)
    with mock.patch.object(store, "_connect", side_effect=sqlite3.OperationalError("disk full")):
        with pytest.raises(sqlite3.OperationalError):
            store.save_readings([_sample_reading("test_em_diskfull")])


def test_unreachable_meter_does_not_block_healthy_controller():
    controllers = [
        {
            "controller_name": "DEAD-CTRL",
            "controller_net_id": "192.0.2.10.1.1",
            "items": [
                {
                    "id": "em_dead",
                    "name": "Dead Meter",
                    "parameters": [
                        {"PLCVariableName": "x", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "totalWatts", "columnName": "total_watts", "dbWrite": True}
                    ],
                }
            ],
        },
        {
            "controller_name": "HEALTHY-CTRL",
            "controller_net_id": "192.168.20.55.1.1",
            "items": [
                {
                    "id": "em_ok",
                    "name": "Healthy Meter",
                    "parameters": [
                        {"PLCVariableName": "w", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "totalWatts", "columnName": "total_watts", "dbWrite": True},
                        {"PLCVariableName": "pf", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "powerFactor", "columnName": "power_factor", "dbWrite": True},
                        {"PLCVariableName": "vll", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "VLLAverage", "columnName": "VLL_average", "dbWrite": True},
                        {"PLCVariableName": "vln", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "VLNAverage", "columnName": "VLN_average", "dbWrite": True},
                        {"PLCVariableName": "amp", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "avgAmp", "columnName": "avg_ampere", "dbWrite": True},
                        {"PLCVariableName": "kwh", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "Kwh", "columnName": "kwh", "dbWrite": True},
                    ],
                }
            ],
        },
    ]

    class FakeConn:
        def __init__(self, net_id, port):
            self.net_id = net_id

        def set_timeout(self, ms):
            pass

        def open(self):
            if self.net_id == "192.0.2.10.1.1":
                raise OSError("Target controller unreachable")

        def read_by_name(self, name, dtype):
            return 42.0

        def close(self):
            pass

    with mock.patch("plc.pyads.Connection", FakeConn):
        db_readings, mqtt_items, failed_ctrls = plc.poll_controllers(
            controllers, port=851, poll_timeout_seconds=5, throttler=ErrorThrottler(0)
        )

    assert failed_ctrls == 1
    assert len(db_readings) == 1
    assert db_readings[0]["meter_id"] == "em_ok"
    assert db_readings[0]["total_watts"] == 42.0


def test_missing_and_placeholder_config_validation(tmp_path):
    env_file = tmp_path / ".env"
    cfg_file = tmp_path / "config.json"

    # Missing .env
    with pytest.raises(ConfigError, match="Missing .env"):
        load_and_validate_config(str(env_file), str(cfg_file))

    # Placeholder values in .env
    env_file.write_text("MYSQL_HOST=CHANGE_ME\nMYSQL_PORT=3306\n", encoding="utf-8")
    cfg_file.write_text(json.dumps({}), encoding="utf-8")
    with pytest.raises(ConfigError, match="MYSQL_HOST"):
        load_and_validate_config(str(env_file), str(cfg_file))


def test_unreachable_single_meter_does_not_stop_other_meters_on_same_controller():
    controllers = [
        {
            "controller_name": "SHARED-CTRL",
            "controller_net_id": "192.168.20.55.1.1",
            "items": [
                {
                    "id": "em_bad_meter",
                    "name": "Bad Meter",
                    "parameters": [
                        {"PLCVariableName": "bad_w", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "totalWatts", "columnName": "total_watts", "dbWrite": True},
                    ],
                },
                {
                    "id": "em_good_meter",
                    "name": "Good Meter",
                    "parameters": [
                        {"PLCVariableName": "w", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "totalWatts", "columnName": "total_watts", "dbWrite": True},
                        {"PLCVariableName": "pf", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "powerFactor", "columnName": "power_factor", "dbWrite": True},
                        {"PLCVariableName": "vll", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "VLLAverage", "columnName": "VLL_average", "dbWrite": True},
                        {"PLCVariableName": "vln", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "VLNAverage", "columnName": "VLN_average", "dbWrite": True},
                        {"PLCVariableName": "amp", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "avgAmp", "columnName": "avg_ampere", "dbWrite": True},
                        {"PLCVariableName": "kwh", "PLCVariableDataType": pyads.PLCTYPE_REAL, "MQTTVariableName": "Kwh", "columnName": "kwh", "dbWrite": True},
                    ],
                },
            ],
        }
    ]

    class FakeConn:
        def __init__(self, net_id, port):
            pass

        def set_timeout(self, ms):
            pass

        def open(self):
            pass

        def read_by_name(self, name, dtype):
            if name == "GVL.bad_w":
                raise OSError("Meter read timeout")
            return 55.0

        def close(self):
            pass

    with mock.patch("plc.pyads.Connection", FakeConn):
        db_readings, mqtt_items, failed_ctrls = plc.poll_controllers(
            controllers, port=851, poll_timeout_seconds=5, throttler=ErrorThrottler(0)
        )

    assert failed_ctrls == 0
    assert len(db_readings) == 1
    assert db_readings[0]["meter_id"] == "em_good_meter"


def test_sqlite_nan_records_actual_constraint_reason(tmp_path):
    db_path = str(tmp_path / "nan_reason.db")
    store = SQLiteStore(db_path)
    inserted, dups, conflicts = store.save_readings([_sample_reading("test_em_nan", total_watts=float("nan"))])
    assert (inserted, dups, conflicts) == (0, 0, 1)
    conn = sqlite3.connect(db_path)
    reason = conn.execute("SELECT reason FROM failed_records").fetchone()[0]
    conn.close()
    assert "NOT NULL constraint failed" in reason


def test_gvl_loads_exact_controller_net_ids_without_hardcoding():
    import gvl
    controllers = {c["controller_name"]: c["controller_net_id"] for c in gvl.parameter_list[0]["controllers"]}
    assert controllers == {
        "ELECTRIC-PANEL-ROOM-CX": "192.168.20.55.1.1",
        "DOMESTIC-FLUSHING-CX": "192.168.20.60.1.1",
        "FIRE-PUMPS-CX": "192.168.20.56.1.1",
        "UB-JET-FAN": "192.168.20.62.1.1",
    }


@pytest.mark.parametrize(
    "bad_net_id",
    [
        "CHANGE_ME",
        "192.168.20.55",          # only 4 octets
        "192.168.20.55.1",        # only 5 octets
        "192.168.20.55.1.1.1",    # 7 octets
        "192.168.20.999.1.1",     # octet > 255
        "192.168.20.abc.1.1",     # non-numeric
    ],
)
def test_invalid_ams_net_id_raises_clear_error(tmp_path, bad_net_id):
    env_file = tmp_path / ".env"
    cfg_file = tmp_path / "config.json"

    env_file.write_text(
        "\n".join(
            [
                "MYSQL_HOST=localhost",
                "MYSQL_PORT=3306",
                "MYSQL_USER=user",
                "MYSQL_PASSWORD=pass",
                "MYSQL_DATABASE=db",
                "MQTT_BROKER_URL=localhost",
                "MQTT_PORT=1883",
                "MQTT_USERNAME=u",
                "MQTT_PASSWORD=p",
                f"PLC_NET_ID_ELECTRIC_PANEL_ROOM={bad_net_id}",
                "PLC_NET_ID_DOMESTIC_FLUSHING=192.168.20.60.1.1",
                "PLC_NET_ID_FIRE_PUMPS=192.168.20.56.1.1",
                "PLC_NET_ID_UB_JET_FAN=192.168.20.62.1.1",
            ]
        ),
        encoding="utf-8",
    )
    cfg_file.write_text(
        json.dumps(
            {
                "mysql": {"table": "lightbridge_test_electric_meters", "connect_timeout_seconds": 10},
                "sqlite": {"path": "data/test.db"},
                "intervals": {
                    "collection_interval_seconds": 600,
                    "sync_interval_seconds": 1800,
                    "sync_batch_size": 100,
                    "loop_sleep_seconds": 2,
                    "plc_poll_timeout_seconds": 10,
                    "mqtt_retry_seconds": 30,
                },
                "plc": {
                    "controller_port": 851,
                    "enable_reset_meter_values": False,
                    "timezone": "Asia/Kolkata",
                    "controllers": {
                        "ELECTRIC-PANEL-ROOM-CX": {"net_id_env": "PLC_NET_ID_ELECTRIC_PANEL_ROOM"},
                        "DOMESTIC-FLUSHING-CX": {"net_id_env": "PLC_NET_ID_DOMESTIC_FLUSHING"},
                        "FIRE-PUMPS-CX": {"net_id_env": "PLC_NET_ID_FIRE_PUMPS"},
                        "UB-JET-FAN": {"net_id_env": "PLC_NET_ID_UB_JET_FAN"},
                    },
                },
                "logging": {
                    "file": "logs/test.log",
                    "level": "INFO",
                    "max_bytes": 1048576,
                    "backup_count": 2,
                    "error_cooldown_seconds": 60,
                },
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(ConfigError, match="PLC_NET_ID_ELECTRIC_PANEL_ROOM"):
        load_and_validate_config(str(env_file), str(cfg_file))


def test_finds_env_when_run_from_different_working_directory(tmp_path):
    import subprocess
    res = subprocess.run(
        [sys.executable, "-c", "import sys; sys.path.insert(0, r'c:\\Vishal\\lightbridge_Energy_Meters'); import gvl; print(len(gvl.parameter_list[0]['controllers']))"],
        cwd=str(tmp_path),
        capture_output=True,
        text=True,
        check=True,
    )
    assert res.stdout.strip() == "4"


def _write_valid_env_and_cfg(tmp_path, timezone_value="Asia/Kolkata"):
    env_file = tmp_path / ".env"
    cfg_file = tmp_path / "config.json"
    env_file.write_text(
        "\n".join(
            [
                "MYSQL_HOST=localhost",
                "MYSQL_PORT=3306",
                "MYSQL_USER=user",
                "MYSQL_PASSWORD=pass",
                "MYSQL_DATABASE=db",
                "MQTT_BROKER_URL=localhost",
                "MQTT_PORT=1883",
                "MQTT_USERNAME=user",
                "MQTT_PASSWORD=pass",
                "PLC_NET_ID_ELECTRIC_PANEL_ROOM=192.168.1.10.1.1",
                "PLC_NET_ID_DOMESTIC_FLUSHING=192.168.1.11.1.1",
                "PLC_NET_ID_FIRE_PUMPS=192.168.1.12.1.1",
                "PLC_NET_ID_UB_JET_FAN=192.168.1.13.1.1",
            ]
        ),
        encoding="utf-8",
    )
    cfg_file.write_text(
        json.dumps(
            {
                "mysql": {"table": "lightbridge_test_electric_meters", "connect_timeout_seconds": 10},
                "sqlite": {"path": "data/test.db"},
                "intervals": {
                    "collection_interval_seconds": 600,
                    "sync_interval_seconds": 1800,
                    "sync_batch_size": 100,
                    "loop_sleep_seconds": 2,
                    "plc_poll_timeout_seconds": 10,
                    "mqtt_retry_seconds": 30,
                },
                "plc": {
                    "controller_port": 851,
                    "enable_reset_meter_values": False,
                    "timezone": timezone_value,
                    "controllers": {
                        "ELECTRIC-PANEL-ROOM-CX": {"net_id_env": "PLC_NET_ID_ELECTRIC_PANEL_ROOM"},
                        "DOMESTIC-FLUSHING-CX": {"net_id_env": "PLC_NET_ID_DOMESTIC_FLUSHING"},
                        "FIRE-PUMPS-CX": {"net_id_env": "PLC_NET_ID_FIRE_PUMPS"},
                        "UB-JET-FAN": {"net_id_env": "PLC_NET_ID_UB_JET_FAN"},
                    },
                },
                "logging": {
                    "file": "logs/test.log",
                    "level": "INFO",
                    "max_bytes": 1048576,
                    "backup_count": 2,
                    "error_cooldown_seconds": 60,
                },
            }
        ),
        encoding="utf-8",
    )
    return str(env_file), str(cfg_file)


def test_invalid_timezone_name_is_rejected(tmp_path):
    env_path, cfg_path = _write_valid_env_and_cfg(tmp_path, timezone_value="Asia/Kolkataa")
    with pytest.raises(ConfigError, match="Asia/Kolkataa.*is not a valid IANA timezone"):
        load_and_validate_config(env_path, cfg_path)


def test_unavailable_timezone_database_reports_tzdata_hint(tmp_path, monkeypatch):
    import config_loader
    from zoneinfo import ZoneInfoNotFoundError

    env_path, cfg_path = _write_valid_env_and_cfg(tmp_path, timezone_value="Asia/Kolkata")

    def _raise_not_found(_name):
        raise ZoneInfoNotFoundError("No time zone found")

    monkeypatch.setattr(config_loader, "ZoneInfo", _raise_not_found)
    monkeypatch.setattr(config_loader, "available_timezones", lambda: set())

    with pytest.raises(ConfigError, match="py -m pip install tzdata"):
        load_and_validate_config(env_path, cfg_path)


def test_record_alert_to_mysql_and_offline_graceful(tmp_path, app_cfg):
    db_path = str(tmp_path / "alerts.db")
    store = SQLiteStore(db_path)
    stop_event = threading.Event()
    throttler = ErrorThrottler(cooldown_seconds=60)
    unique_msg = "Test alert from test_pipeline.py"

    worker = SyncWorker(
        sqlite_store=store,
        mysql_cfg=app_cfg["mysql"],
        sync_interval_seconds=1800,
        batch_size=100,
        timezone_name="Asia/Kolkata",
        throttler=throttler,
        stop_event=stop_event,
    )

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
        cur.execute(
            f"DELETE FROM {app_cfg['mysql']['alerts_table']} WHERE message = %s",
            (unique_msg,),
        )
        conn.commit()

        assert worker.record_alert(3, unique_msg, dt_str="2026-12-29 12:00:00") is True
        cur.execute(
            f"SELECT dt, type, message, ack FROM {app_cfg['mysql']['alerts_table']} WHERE message = %s",
            (unique_msg,),
        )
        row = cur.fetchone()
        assert row is not None
        assert row[1] == 3
        assert row[2] == unique_msg
        assert row[3] == 0

        # Cleanup test alert row
        cur.execute(
            f"DELETE FROM {app_cfg['mysql']['alerts_table']} WHERE message = %s",
            (unique_msg,),
        )
        conn.commit()
        cur.close()
    finally:
        conn.close()

    # Offline MySQL must not raise
    bad_cfg = dict(app_cfg["mysql"], host="127.0.0.1", port=3399, connect_timeout_seconds=1)
    offline_worker = SyncWorker(
        sqlite_store=store,
        mysql_cfg=bad_cfg,
        sync_interval_seconds=1800,
        batch_size=100,
        timezone_name="Asia/Kolkata",
        throttler=throttler,
        stop_event=stop_event,
    )
    assert offline_worker.record_alert(1, "Offline test alert") is False


def test_mqtt_broker_url_normalization():
    import mqtt_service

    assert mqtt_service._normalize_broker_host("broker.example.com") == "broker.example.com"
    assert mqtt_service._normalize_broker_host("mqtts://broker.example.com:8883") == "broker.example.com"
    assert mqtt_service._normalize_broker_host("mqtt://broker.example.com/path") == "broker.example.com"
