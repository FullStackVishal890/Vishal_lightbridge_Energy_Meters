"""Unit tests for PLC connectivity classification, restart reconciliation, and email alert delivery."""

import json
import os
import tempfile
import threading
import time
import unittest
from unittest.mock import MagicMock, patch

import config_loader
import email_service

with patch.object(
    config_loader,
    "load_and_validate_config",
    return_value={
        "plc": {
            "controllers": {
                "ELECTRIC-PANEL-ROOM-CX": "192.168.20.55.1.1",
                "DOMESTIC-FLUSHING-CX": "192.168.20.54.1.1",
                "FIRE-PUMPS-CX": "192.168.20.56.1.1",
                "UB-JET-FAN": "192.168.20.57.1.1",
            }
        }
    },
):
    import main
    import plc
from sqlite_store import SQLiteStore


def _make_controller(net_id: str, name: str) -> dict:
    return {
        "controller_name": name,
        "controller_net_id": net_id,
        "items": [
            {
                "id": f"m_{name}",
                "name": f"Meter {name}",
                "parameters": [
                    {
                        "PLCVariableName": "var1",
                        "PLCVariableDataType": 1,
                        "MQTTVariableName": "v1",
                        "columnName": "kwh",
                        "dbWrite": True,
                    },
                    {
                        "PLCVariableName": "var2",
                        "PLCVariableDataType": 1,
                        "MQTTVariableName": "v2",
                        "columnName": "total_watts",
                        "dbWrite": True,
                    },
                ],
            }
        ],
    }


class TestPLCAlertsAndEmail(unittest.TestCase):
    def setUp(self):
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp_dir.name, "test.db")
        self.store = SQLiteStore(self.db_path)
        self.stop_event = threading.Event()
        self.sent_emails = []
        self.managers = []
        self.email_cfg = {
            "url": "https://example.invalid/email",
            "username": "test_user",
            "password": "test_password",
            "recipients": ["prod@example.invalid"],
            "test_recipients": ["qa-test@example.invalid"],
            "retry_delay_seconds": 1,
        }

    def tearDown(self):
        self.stop_event.set()
        for m in self.managers:
            if m._worker_thread is not None and m._worker_thread.is_alive():
                m._signal_worker()
                m._worker_thread.join(timeout=2.0)
        self.store.close()
        self.tmp_dir.cleanup()

    def _make_manager(self, sender_fn=None):
        mgr = email_service.EmailAlertManager(
            self.email_cfg,
            self.store,
            stop_event=self.stop_event,
            sender_fn=sender_fn or self._mock_sender,
            mode="test",
        )
        self.managers.append(mgr)
        return mgr

    def _mock_sender(self, cfg, subject, body, recipients=None, mode="test"):
        self.sent_emails.append({"subject": subject, "recipients": recipients, "mode": mode})
        return True

    def test_wrong_id_and_restore_without_restart(self):
        ctrl = _make_controller("192.168.1.99.1.1", "FIRE-PUMPS-CX")
        mgr = self._make_manager()
        tracker = main.PLCConnectionTracker(
            [ctrl], self.store, mgr, failure_threshold=1, disconnect_confirm_seconds=0.0
        )

        # Wrong ID / Missing ADS route: open() succeeds, GVL.controller_available fails
        fake_conn = MagicMock()
        fake_conn.read_by_name.side_effect = RuntimeError("Missing ADS routes (7)")
        with patch("plc.pyads.Connection", return_value=fake_conn):
            statuses = {}
            plc.poll_controllers([ctrl], 851, 2.0, controller_statuses_out=statuses)
        self.assertEqual(statuses[ctrl["controller_net_id"]], plc.STATUS_DISCONNECTED)

        tracker.process_poll_results(statuses, is_scheduled_cycle=True)
        mgr.process_due_once()
        self.assertEqual(len(self.sent_emails), 1)
        self.assertIn("PLC ERROR ALERT", self.sent_emails[0]["subject"])
        self.assertEqual(self.sent_emails[0]["recipients"], "qa-test@example.invalid")

        # Correct ID restored
        tracker.process_poll_results({ctrl["controller_net_id"]: plc.STATUS_CONNECTED}, is_scheduled_cycle=True)
        mgr.process_due_once()
        self.assertEqual(len(self.sent_emails), 2)
        self.assertIn("PLC RECONNECTED", self.sent_emails[1]["subject"])

    def test_wrong_id_and_restore_across_restarts(self):
        # 1. Start with wrong ID -> 1 disconnect email
        wrong_ctrl = _make_controller("192.168.1.250.1.1", "ELECTRIC-PANEL-ROOM-CX")
        mgr1 = self._make_manager()
        t1 = main.PLCConnectionTracker([wrong_ctrl], self.store, mgr1, failure_threshold=1, disconnect_confirm_seconds=0.0)
        t1.reconcile_startup({wrong_ctrl["controller_net_id"]: False})
        mgr1.process_due_once()
        self.assertEqual(len(self.sent_emails), 1)
        self.assertIn("PLC ERROR ALERT", self.sent_emails[0]["subject"])

        # 2. Restart while still wrong ID -> 0 repeat emails
        mgr2 = self._make_manager()
        t2 = main.PLCConnectionTracker([wrong_ctrl], self.store, mgr2, failure_threshold=1, disconnect_confirm_seconds=0.0)
        t2.reconcile_startup({wrong_ctrl["controller_net_id"]: False})
        mgr2.process_due_once()
        self.assertEqual(len(self.sent_emails), 1)

        # 3. Restore correct ID & restart -> 1 reconnect email
        good_ctrl = _make_controller("192.168.20.55.1.1", "ELECTRIC-PANEL-ROOM-CX")
        mgr3 = self._make_manager()
        t3 = main.PLCConnectionTracker([good_ctrl], self.store, mgr3, failure_threshold=1, disconnect_confirm_seconds=0.0)
        t3.reconcile_startup({good_ctrl["controller_net_id"]: True})
        mgr3.process_due_once()
        self.assertEqual(len(self.sent_emails), 2)
        self.assertIn("PLC RECONNECTED", self.sent_emails[1]["subject"])

    def test_long_outage_no_repeats(self):
        ctrl = _make_controller("192.168.20.56.1.1", "FIRE-PUMPS-CX")
        mgr = self._make_manager()
        tracker = main.PLCConnectionTracker([ctrl], self.store, mgr, failure_threshold=1, disconnect_confirm_seconds=0.0)

        for _ in range(10):
            tracker.process_poll_results({ctrl["controller_net_id"]: plc.STATUS_DISCONNECTED}, is_scheduled_cycle=True)
            mgr.process_due_once()

        self.assertEqual(len(self.sent_emails), 1)

    def test_api_failure_retried_and_not_marked_sent(self):
        # Empty dict or explicit error payloads must NOT be treated as sent
        for bad_json in ({}, {"success": False}, {"status": "error"}):
            resp = MagicMock(status_code=200)
            resp.json.return_value = bad_json
            with patch("email_service.requests.post", return_value=resp):
                self.assertFalse(
                    email_service.send_email(self.email_cfg, "Subj", "<b>Body</b>", mode="test")
                )

        # Outbox stays pending on failure, then marks sent on explicit success
        mgr = self._make_manager(sender_fn=email_service.send_email)
        self.store.enqueue_email("k1", None, "disconnection", "Subj", "<b>Body</b>", "qa-test@example.invalid")

        bad_resp = MagicMock(status_code=200)
        bad_resp.json.return_value = {"success": False}
        with patch("email_service.requests.post", return_value=bad_resp):
            sent = mgr.process_due_once()
        self.assertEqual(sent, 0)
        conn = self.store._connect()
        try:
            row = conn.execute("SELECT status, attempts FROM email_outbox WHERE dedup_key='k1'").fetchone()
            self.assertEqual(row["status"], "pending")
            self.assertEqual(row["attempts"], 1)
            with conn:
                conn.execute("UPDATE email_outbox SET next_retry_at='2000-01-01 00:00:00' WHERE dedup_key='k1'")
        finally:
            conn.close()

        good_resp = MagicMock(status_code=200)
        good_resp.json.return_value = {"success": True}
        with patch("email_service.requests.post", return_value=good_resp):
            sent = mgr.process_due_once()
        self.assertEqual(sent, 1)
        conn = self.store._connect()
        try:
            row = conn.execute("SELECT status FROM email_outbox WHERE dedup_key='k1'").fetchone()
            self.assertEqual(row["status"], "sent")
        finally:
            conn.close()

    def test_two_plcs_independent(self):
        c1 = _make_controller("192.168.20.55.1.1", "PLC-1")
        c2 = _make_controller("192.168.20.56.1.1", "PLC-2")
        mgr = self._make_manager()
        tracker = main.PLCConnectionTracker([c1, c2], self.store, mgr, failure_threshold=1, disconnect_confirm_seconds=0.0)

        tracker.process_poll_results(
            {c1["controller_net_id"]: plc.STATUS_DISCONNECTED, c2["controller_net_id"]: plc.STATUS_CONNECTED},
            is_scheduled_cycle=True,
        )
        mgr.process_due_once()
        self.assertEqual(len(self.sent_emails), 1)
        self.assertIn("PLC-1", self.sent_emails[0]["subject"])

        tracker.process_poll_results(
            {c1["controller_net_id"]: plc.STATUS_CONNECTED, c2["controller_net_id"]: plc.STATUS_DISCONNECTED},
            is_scheduled_cycle=True,
        )
        mgr.process_due_once()
        self.assertEqual(len(self.sent_emails), 3)
        subjects = [e["subject"] for e in self.sent_emails[1:]]
        self.assertTrue(any("PLC RECONNECTED - PLC-1" in s for s in subjects))
        self.assertTrue(any("PLC ERROR ALERT - PLC-2" in s for s in subjects))

    def _write_temp_env(self, path: str, fire_net_id: str) -> None:
        lines = [
            "MYSQL_HOST=127.0.0.1",
            "MYSQL_PORT=3306",
            "MYSQL_USER=test_user",
            "MYSQL_PASSWORD=test_pass",
            "MYSQL_DATABASE=test_db",
            "MQTT_MODE=main",
            "MQTT_BROKER=127.0.0.1",
            "MQTT_PORT=1883",
            "MQTT_USE_TLS=false",
            "MQTT_CLIENT_ID=test_client",
            "PLC_NET_ID_ELECTRIC_PANEL_ROOM=192.168.20.55.1.1",
            "PLC_NET_ID_DOMESTIC_FLUSHING=192.168.20.54.1.1",
            f"PLC_NET_ID_FIRE_PUMPS={fire_net_id}",
            "PLC_NET_ID_UB_JET_FAN=192.168.20.57.1.1",
        ]
        with open(path, "w", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")

    def _write_temp_config(self, path: str, port: int = 851) -> None:
        cfg_data = {
            "mysql": {
                "table": "test_table",
                "alerts_table": "test_alerts",
                "test_table": "test_table_dev",
                "test_alerts_table": "test_alerts_dev",
                "plc_events_table": "test_plc_events",
                "test_plc_events_table": "test_plc_events_dev",
                "connect_timeout_seconds": 10,
                "read_timeout_seconds": 15,
                "write_timeout_seconds": 15,
                "pool_size": 3,
            },
            "sqlite": {
                "path": os.path.join(self.tmp_dir.name, "main.db"),
                "test_path": os.path.join(self.tmp_dir.name, "test.db"),
            },
            "intervals": {
                "collection_interval_seconds": 600,
                "sync_interval_seconds": 1800,
                "startup_sync_delay_seconds": 5,
                "sync_batch_size": 100,
                "sync_batch_pause_seconds": 0.5,
                "sync_max_batches_per_cycle": 50,
                "loop_sleep_seconds": 0.1,
                "plc_read_timeout_seconds": 1,
                "plc_poll_timeout_seconds": 5,
                "plc_cycle_timeout_seconds": 10,
                "plc_ads_batch_size": 100,
                "plc_health_check_interval_seconds": 0.2,
                "mqtt_retry_seconds": 30,
            },
            "plc": {
                "controller_port": port,
                "enable_reset_meter_values": False,
                "timezone": "Asia/Kolkata",
                "disconnect_failure_threshold": 1,
                "disconnect_confirm_seconds": 0,
                "controllers": {
                    "ELECTRIC-PANEL-ROOM-CX": {"net_id_env": "PLC_NET_ID_ELECTRIC_PANEL_ROOM"},
                    "DOMESTIC-FLUSHING-CX": {"net_id_env": "PLC_NET_ID_DOMESTIC_FLUSHING"},
                    "FIRE-PUMPS-CX": {"net_id_env": "PLC_NET_ID_FIRE_PUMPS"},
                    "UB-JET-FAN": {"net_id_env": "PLC_NET_ID_UB_JET_FAN"},
                },
            },
            "logging": {
                "file": os.path.join(self.tmp_dir.name, "app.log"),
                "level": "INFO",
                "max_bytes": 1048576,
                "backup_count": 2,
                "error_cooldown_seconds": 60,
            },
            "email": {
                "url": "https://example.invalid/email",
                "username": "test_user",
                "password": "test_password",
                "recipients": ["qa-test@example.invalid"],
                "timeout_seconds": 5,
                "max_retries": 2,
                "retry_delay_seconds": 0,
                "retry_interval_seconds": 60,
            },
        }
        with open(path, "w", encoding="utf-8") as f:
            json.dump(cfg_data, f)

    def _count_plc_events(self, plc_name: str):
        conn = self.store._connect()
        try:
            rows = conn.execute(
                "SELECT id, plc_identifier, plc_name, status, disconnected_time, reconnected_time "
                "FROM plc_connection_events WHERE plc_name = ? ORDER BY id ASC",
                (plc_name,),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def test_hot_reload_plc_id_and_port_without_restart(self):
        import gvl

        env_path = os.path.join(self.tmp_dir.name, ".env")
        cfg_path = os.path.join(self.tmp_dir.name, "config.json")
        good_fire_id = "192.168.20.56.1.1"
        wrong_fire_id = "192.168.1.99.1.1"

        self._write_temp_env(env_path, good_fire_id)
        self._write_temp_config(cfg_path, port=851)

        cfg = config_loader.load_and_validate_config(env_path, cfg_path)
        orig_controllers = [dict(c) for c in gvl.parameter_list[0]["controllers"]]
        orig_port = gvl.controller_port
        try:
            gvl.apply_controller_net_ids(cfg["plc"]["controllers"])
            gvl.controller_port = cfg["plc"]["controller_port"]

            mgr = self._make_manager()
            tracker = main.PLCConnectionTracker(
                gvl.parameter_list[0]["controllers"],
                self.store,
                mgr,
                failure_threshold=cfg["plc"]["disconnect_failure_threshold"],
                collection_interval_seconds=cfg["intervals"]["collection_interval_seconds"],
                disconnect_confirm_seconds=cfg["plc"]["disconnect_confirm_seconds"],
                timezone_name=cfg["plc"]["timezone"],
            )
            watcher = main.PLCConfigWatcher(env_path=env_path, config_path=cfg_path)

            def fake_pyads_conn(net_id, port):
                c = MagicMock()
                if net_id == wrong_fire_id or port != 851:
                    c.read_by_name.side_effect = RuntimeError(f"Unreachable {net_id}:{port}")
                else:
                    c.read_by_name.return_value = True
                return c

            def run_check_cycle():
                reloaded = watcher.check_and_reload(cfg)
                if reloaded is not None:
                    gvl.apply_controller_net_ids(reloaded["plc"]["controllers"])
                    gvl.controller_port = reloaded["plc"]["controller_port"]
                    cfg["plc"] = reloaded["plc"]
                    tracker.reload_controllers(
                        gvl.parameter_list[0]["controllers"],
                        failure_threshold=cfg["plc"]["disconnect_failure_threshold"],
                        collection_interval_seconds=cfg["intervals"]["collection_interval_seconds"],
                        disconnect_confirm_seconds=cfg["plc"]["disconnect_confirm_seconds"],
                        timezone_name=cfg["plc"]["timezone"],
                    )
                with patch("plc.pyads.Connection", side_effect=fake_pyads_conn):
                    statuses = plc.check_controllers_status(timeout_seconds=1.0)
                tracker.process_poll_results(
                    {nid: (plc.STATUS_CONNECTED if ok else plc.STATUS_DISCONNECTED) for nid, ok in statuses.items()},
                    is_scheduled_cycle=True,
                )
                mgr.process_due_once()

            # 1. Start with correct settings -> all connected, 0 emails
            run_check_cycle()
            self.assertEqual(len(self.sent_emails), 0)

            # 2. Change to wrong PLC ID in .env -> 1 disconnect email
            time.sleep(0.02)
            self._write_temp_env(env_path, wrong_fire_id)
            run_check_cycle()
            self.assertEqual(len(self.sent_emails), 1)
            self.assertIn("PLC ERROR ALERT - FIRE-PUMPS-CX", self.sent_emails[0]["subject"])
            self.assertEqual(len(self._count_plc_events("FIRE-PUMPS-CX")), 1)

            # 3. Wait several check cycles -> no more emails
            for _ in range(3):
                run_check_cycle()
            self.assertEqual(len(self.sent_emails), 1)
            self.assertEqual(len(self._count_plc_events("FIRE-PUMPS-CX")), 1)

            # 4. Restore correct ID in .env -> 1 connect email
            time.sleep(0.02)
            self._write_temp_env(env_path, good_fire_id)
            run_check_cycle()
            self.assertEqual(len(self.sent_emails), 2)
            self.assertIn("PLC RECONNECTED - FIRE-PUMPS-CX", self.sent_emails[1]["subject"])
            events = self._count_plc_events("FIRE-PUMPS-CX")
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["status"], "connected")

            # 5a. Repeat 2-4 once more
            time.sleep(0.02)
            self._write_temp_env(env_path, wrong_fire_id)
            run_check_cycle()
            for _ in range(2):
                run_check_cycle()
            self.assertEqual(len(self.sent_emails), 3)
            self.assertIn("PLC ERROR ALERT - FIRE-PUMPS-CX", self.sent_emails[2]["subject"])

            time.sleep(0.02)
            self._write_temp_env(env_path, good_fire_id)
            run_check_cycle()
            self.assertEqual(len(self.sent_emails), 4)
            self.assertIn("PLC RECONNECTED - FIRE-PUMPS-CX", self.sent_emails[3]["subject"])
            self.assertEqual(len(self._count_plc_events("FIRE-PUMPS-CX")), 2)

            # 5b. Half-saved / invalid .env keeps last valid settings and sends no false alerts
            time.sleep(0.02)
            self._write_temp_env(env_path, "INVALID_NET_ID")
            run_check_cycle()
            self.assertEqual(len(self.sent_emails), 4)
            self.assertEqual(cfg["plc"]["controllers"]["FIRE-PUMPS-CX"], good_fire_id)

            # 5c. Change controller_port in config.json -> all 4 PLCs disconnect once, then reconnect when restored
            time.sleep(0.02)
            self._write_temp_env(env_path, good_fire_id)
            self._write_temp_config(cfg_path, port=852)
            run_check_cycle()
            for _ in range(2):
                run_check_cycle()
            self.assertEqual(len(self.sent_emails), 8)  # 4 disconnect alerts (one per PLC)

            time.sleep(0.02)
            self._write_temp_config(cfg_path, port=851)
            run_check_cycle()
            self.assertEqual(len(self.sent_emails), 12)  # 4 reconnect alerts

            # 6. Restart once and confirm startup behaviour is unchanged (all connected, no duplicate emails)
            mgr_restart = self._make_manager()
            tracker_restart = main.PLCConnectionTracker(
                gvl.parameter_list[0]["controllers"],
                self.store,
                mgr_restart,
                failure_threshold=cfg["plc"]["disconnect_failure_threshold"],
                collection_interval_seconds=cfg["intervals"]["collection_interval_seconds"],
                disconnect_confirm_seconds=cfg["plc"]["disconnect_confirm_seconds"],
                timezone_name=cfg["plc"]["timezone"],
            )
            with patch("plc.pyads.Connection", side_effect=fake_pyads_conn):
                startup_statuses = plc.check_controllers_status(timeout_seconds=1.0)
            tracker_restart.reconcile_startup(startup_statuses)
            mgr_restart.process_due_once()
            self.assertEqual(len(self.sent_emails), 12)
        finally:
            gvl.parameter_list[0]["controllers"] = orig_controllers
            gvl.controller_port = orig_port


if __name__ == "__main__":
    unittest.main(verbosity=2)
