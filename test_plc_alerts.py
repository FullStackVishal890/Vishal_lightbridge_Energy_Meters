"""Unit tests for PLC connectivity classification, restart reconciliation, and email alert delivery."""

import os
import tempfile
import threading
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
        # HTTP 200 with null or empty dict must NOT be treated as sent
        for bad_json in (None, {}, {"success": False}, {"status": "error"}):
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
        bad_resp.json.return_value = None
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


if __name__ == "__main__":
    unittest.main(verbosity=2)
