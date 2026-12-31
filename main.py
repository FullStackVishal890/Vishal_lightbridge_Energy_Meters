"""Main entry point for lightbridge_Energy_Meters."""

from datetime import datetime, timedelta
import json
import logging
import signal
import sys
import threading
import time
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo

from config_loader import ConfigError, load_and_validate_config
from email_service import EmailAlertManager, get_missing_email_keys
from logger_setup import ErrorThrottler, setup_logging
from sqlite_store import SQLiteStore, SingleInstanceError, SingleInstanceLock
from sync_worker import SyncWorker

logger = logging.getLogger(__name__)


def next_aligned_slot(now_dt: datetime, interval_seconds: float) -> datetime:
    """Return the next wall-clock-aligned slot (e.g. :00, :10, :20) in now_dt's timezone."""
    midnight = now_dt.replace(hour=0, minute=0, second=0, microsecond=0)
    elapsed = (now_dt - midnight).total_seconds()
    next_index = int(elapsed // interval_seconds) + 1
    return midnight + timedelta(seconds=next_index * interval_seconds)


def _handle_reset_meter_values(cfg: dict, controllers: list) -> None:
    """Write GVL.resetMeterValues only if explicitly enabled in config (never in test mode)."""
    if cfg.get("mode") == "test" or not cfg["plc"]["enable_reset_meter_values"]:
        return
    dt = datetime.now(ZoneInfo(cfg["plc"]["timezone"]))
    should_reset = dt.minute in (6, 16, 26, 36, 46, 56) and dt.second < 30
    plc.write_reset_meter_values(controllers, cfg["plc"]["controller_port"], should_reset)


class PLCConnectionTracker:
    """Tracks per-PLC connection state, consecutive failures, DB persistence, and email alerts."""

    def __init__(
        self,
        controllers: list,
        sqlite_store: Optional[SQLiteStore],
        email_manager: EmailAlertManager,
        failure_threshold: int = 3,
        timezone_name: str = "Asia/Kolkata",
        on_event_updated: Optional[Any] = None,
    ):
        self.sqlite_store = sqlite_store
        self.email_manager = email_manager
        self.failure_threshold = max(1, int(failure_threshold))
        self.tz = ZoneInfo(timezone_name)
        self.on_event_updated = on_event_updated
        self._states: Dict[str, Dict[str, Any]] = {}
        for ctrl in controllers:
            net_id = ctrl["controller_net_id"]
            self._states[net_id] = {
                "plc_identifier": net_id,
                "plc_name": ctrl.get("controller_name", net_id),
                "status": "connected",
                "consecutive_failures": 0,
                "in_mem_event": None,
            }

    def _now_str(self) -> str:
        return datetime.now(self.tz).strftime("%Y-%m-%d %H:%M:%S")

    def reconcile_startup(self, startup_statuses: Dict[str, bool]) -> None:
        """Reconcile startup PLC probe results with persisted DB events without duplicate emails."""
        now_str = self._now_str()
        for net_id, state in self._states.items():
            plc_name = state["plc_name"]
            is_connected = bool(startup_statuses.get(net_id, True))

            open_event: Optional[Dict[str, Any]] = None
            if self.sqlite_store is not None:
                try:
                    open_event = self.sqlite_store.get_open_plc_event(net_id, plc_name=plc_name)
                except Exception as exc:
                    logger.error("DB read failed checking startup PLC state for %s: %s", plc_name, exc)

            if not is_connected:
                state["status"] = "disconnected"
                state["consecutive_failures"] = self.failure_threshold
                if open_event is not None:
                    if open_event.get("plc_identifier") != net_id and self.sqlite_store is not None:
                        try:
                            updated = self.sqlite_store.update_open_plc_identifier(
                                open_event["id"], net_id, plc_name
                            )
                            if updated is not None:
                                open_event = updated
                                if self.on_event_updated is not None:
                                    self.on_event_updated()
                        except Exception as exc:
                            logger.error("DB update failed updating PLC Net ID for %s: %s", plc_name, exc)
                    logger.info(
                        "Startup PLC state: %s (%s) is disconnected (open event id=%s, disconnection_email_sent=%s)",
                        plc_name,
                        net_id,
                        open_event.get("id"),
                        open_event.get("disconnection_email_sent"),
                        extra={"file_only": True},
                    )
                    if not int(open_event.get("disconnection_email_sent") or 0):
                        self.email_manager.dispatch_event(open_event)
                else:
                    event = self._record_disconnect(state, now_str)
                    logger.warning(
                        "PLC state change at startup: %s (%s) disconnected at %s",
                        plc_name,
                        net_id,
                        now_str,
                        extra={"terminal": True},
                    )
                    self.email_manager.dispatch_event(event)
            else:
                state["status"] = "connected"
                state["consecutive_failures"] = 0
                if open_event is not None:
                    event = self._record_reconnect(state, now_str, fallback_event=open_event)
                    logger.info(
                        "PLC state change at startup: %s (%s) disconnected -> connected at %s",
                        plc_name,
                        net_id,
                        now_str,
                        extra={"terminal": True},
                    )
                    if event is not None:
                        self.email_manager.dispatch_event(event)

        self.email_manager.retry_pending_events()

    def _record_disconnect(self, state: Dict[str, Any], now_str: str) -> Dict[str, Any]:
        net_id = state["plc_identifier"]
        plc_name = state["plc_name"]
        event: Optional[Dict[str, Any]] = None
        if self.sqlite_store is not None:
            try:
                event = self.sqlite_store.record_plc_disconnect(net_id, plc_name, disconnected_time=now_str)
                logger.info(
                    "DB recorded PLC disconnect: event id=%s (%s)",
                    event.get("id"),
                    plc_name,
                    extra={"file_only": True},
                )
                if self.on_event_updated is not None:
                    self.on_event_updated()
            except Exception as exc:
                logger.error("DB write failed recording PLC disconnect for %s: %s", plc_name, exc)

        if event is None:
            event = {
                "id": None,
                "plc_identifier": net_id,
                "plc_name": plc_name,
                "status": "disconnected",
                "disconnected_time": now_str,
                "reconnected_time": None,
                "disconnection_email_sent": 0,
                "reconnection_email_sent": 0,
            }
            state["in_mem_event"] = event
        else:
            state["in_mem_event"] = None
        return event

    def _record_reconnect(
        self,
        state: Dict[str, Any],
        now_str: str,
        fallback_event: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        net_id = state["plc_identifier"]
        plc_name = state["plc_name"]
        event: Optional[Dict[str, Any]] = None
        if self.sqlite_store is not None:
            try:
                event = self.sqlite_store.record_plc_reconnect(net_id, plc_name, reconnected_time=now_str)
                if event is not None:
                    logger.info(
                        "DB recorded PLC reconnect: event id=%s (%s)",
                        event.get("id"),
                        plc_name,
                        extra={"file_only": True},
                    )
                    if self.on_event_updated is not None:
                        self.on_event_updated()
            except Exception as exc:
                logger.error("DB write failed recording PLC reconnect for %s: %s", plc_name, exc)

        if event is None:
            base = state.get("in_mem_event") or fallback_event
            if base is not None:
                event = dict(base)
                event["status"] = "connected"
                event["reconnected_time"] = now_str
        state["in_mem_event"] = None
        return event

    def process_poll_results(self, poll_statuses: Dict[str, bool]) -> None:
        """Update per-PLC connection state from a poll cycle and trigger DB/email updates."""
        now_str = self._now_str()
        for net_id, is_connected in poll_statuses.items():
            state = self._states.get(net_id)
            if state is None:
                continue
            plc_name = state["plc_name"]

            if is_connected:
                state["consecutive_failures"] = 0
                if state["status"] == "disconnected":
                    state["status"] = "connected"
                    event = self._record_reconnect(state, now_str)
                    logger.info(
                        "PLC state change: %s (%s) disconnected -> connected at %s",
                        plc_name,
                        net_id,
                        now_str,
                        extra={"terminal": True},
                    )
                    if event is not None:
                        self.email_manager.dispatch_event(event)
            else:
                state["consecutive_failures"] += 1
                if state["status"] == "connected" and state["consecutive_failures"] >= self.failure_threshold:
                    state["status"] = "disconnected"
                    event = self._record_disconnect(state, now_str)
                    logger.warning(
                        "PLC state change: %s (%s) connected -> disconnected at %s (consecutive_failures=%d)",
                        plc_name,
                        net_id,
                        now_str,
                        state["consecutive_failures"],
                        extra={"terminal": True},
                    )
                    self.email_manager.dispatch_event(event)


def run() -> int:
    try:
        cfg = load_and_validate_config()
    except ConfigError as exc:
        print(f"STARTUP CONFIG ERROR: {exc}", file=sys.stderr)
        return 1

    import gvl
    import mqtt_service as mqtt
    import plc

    setup_logging(cfg["logging"])
    throttler = ErrorThrottler(cooldown_seconds=cfg["logging"]["error_cooldown_seconds"])

    instance_lock = SingleInstanceLock(cfg["sqlite"]["path"])
    try:
        instance_lock.acquire()
    except SingleInstanceError as exc:
        logger.error("%s; exiting to prevent duplicate DB access", exc, extra={"terminal": True})
        return 1

    stop_event = threading.Event()
    sync_worker = None

    try:
        logger.info(
            "Starting lightbridge_Energy_Meters (mode=%s, PLC->SQLite=%sm/%ss, SQLite->MySQL=%sm/%ss)",
            cfg["mode"],
            int(cfg["intervals"]["collection_interval_seconds"] // 60),
            int(cfg["intervals"]["collection_interval_seconds"]),
            int(cfg["intervals"]["sync_interval_seconds"] // 60),
            int(cfg["intervals"]["sync_interval_seconds"]),
            extra={"terminal": True},
        )
        logger.info(
            "MQTT config | mode=%s | broker=%s:%s | tls=%s | client_id=%s | pub_topic=%s | sub_topic=%s",
            cfg["mode"],
            cfg["mqtt"]["host"],
            cfg["mqtt"]["port"],
            cfg["mqtt"]["use_tls"],
            cfg["mqtt"]["client_id"] or "<auto>",
            cfg["mqtt"]["topic"],
            cfg["mqtt"]["ask_topic"],
            extra={"terminal": True},
        )
        logger.info(
            "Config loaded | mode=%s | mysql_db=%s table=%s alerts_table=%s | sqlite=%s | reset_meter_values=%s",
            cfg["mode"],
            cfg["mysql"]["database"],
            cfg["mysql"]["table"],
            cfg["mysql"]["alerts_table"],
            cfg["sqlite"]["path"],
            False if cfg["mode"] == "test" else cfg["plc"]["enable_reset_meter_values"],
            extra={"file_only": True},
        )

        gvl.controller_port = cfg["plc"]["controller_port"]
        gvl.mqtt_broker_details = cfg["mqtt"]

        missing_email_keys = get_missing_email_keys(cfg.get("email"))
        if missing_email_keys:
            logger.warning(
                "Email config missing key(s): %s (email alerts will stay pending until configured)",
                ", ".join(missing_email_keys),
                extra={"terminal": True},
            )
        else:
            logger.info(
                "Email config loaded | url=%s | recipients=%d | timeout=%ss | max_retries=%d",
                cfg["email"]["url"],
                len(cfg["email"]["recipients"]),
                cfg["email"]["timeout_seconds"],
                cfg["email"]["max_retries"],
                extra={"file_only": True},
            )

        def _signal_handler(signum, _frame):
            logger.info("Received signal %s; initiating clean shutdown...", signum, extra={"file_only": True})
            stop_event.set()

        signal.signal(signal.SIGINT, _signal_handler)
        signal.signal(signal.SIGTERM, _signal_handler)

        sqlite_store = SQLiteStore(cfg["sqlite"]["path"], timezone_name=cfg["plc"]["timezone"])
        pending_at_startup = sqlite_store.count_pending()
        if pending_at_startup > 0:
            logger.info(
                "Found %d pending readings in SQLite from previous run",
                pending_at_startup,
                extra={"file_only": True},
            )

        sync_worker = SyncWorker(
            sqlite_store=sqlite_store,
            mysql_cfg=cfg["mysql"],
            sync_interval_seconds=cfg["intervals"]["sync_interval_seconds"],
            batch_size=cfg["intervals"]["sync_batch_size"],
            timezone_name=cfg["plc"]["timezone"],
            throttler=throttler,
            stop_event=stop_event,
            batch_pause_seconds=cfg["intervals"]["sync_batch_pause_seconds"],
            max_batches_per_cycle=cfg["intervals"]["sync_max_batches_per_cycle"],
            startup_sync_delay_seconds=cfg["intervals"]["startup_sync_delay_seconds"],
        )
        sync_worker.start()

        email_manager = EmailAlertManager(
            email_cfg=cfg["email"],
            sqlite_store=sqlite_store,
            stop_event=stop_event,
            on_event_updated=sync_worker.sync_plc_events_async,
        )
        plc_tracker = PLCConnectionTracker(
            controllers=gvl.parameter_list[0]["controllers"],
            sqlite_store=sqlite_store,
            email_manager=email_manager,
            failure_threshold=cfg["plc"]["disconnect_failure_threshold"],
            timezone_name=cfg["plc"]["timezone"],
            on_event_updated=sync_worker.sync_plc_events_async,
        )

        # Non-blocking startup checks for PLC and MQTT
        startup_statuses = plc.check_controllers_status(
            timeout_seconds=cfg["intervals"]["plc_read_timeout_seconds"]
        )
        plc_tracker.reconcile_startup(startup_statuses)
        mqtt.connect(cfg["mqtt"], throttler=throttler)

        tz = ZoneInfo(cfg["plc"]["timezone"])
        collection_interval = cfg["intervals"]["collection_interval_seconds"]
        loop_sleep = cfg["intervals"]["loop_sleep_seconds"]
        read_timeout = cfg["intervals"]["plc_read_timeout_seconds"]
        poll_timeout = cfg["intervals"]["plc_poll_timeout_seconds"]
        cycle_timeout = cfg["intervals"]["plc_cycle_timeout_seconds"]
        ads_batch_size = cfg["intervals"]["plc_ads_batch_size"]
        email_retry_interval = cfg["email"]["retry_interval_seconds"]
        last_email_retry = time.monotonic()

        next_slot_dt = next_aligned_slot(datetime.now(tz), collection_interval)
        logger.info(
            "Clock-aligned PLC collection scheduled at %s",
            next_slot_dt.strftime("%Y-%m-%d %H:%M:%S"),
            extra={"terminal": True},
        )

        while not stop_event.is_set():
            now_dt = datetime.now(tz)
            collection_due = now_dt >= next_slot_dt
            mqtt_requested = bool(gvl.sendMqttData)

            if collection_due or mqtt_requested:
                device_type = gvl.parameter_list[0]
                controllers = device_type["controllers"]
                slot_str = next_slot_dt.strftime("%Y-%m-%d %H:%M:%S") if collection_due else now_dt.strftime("%Y-%m-%d %H:%M:%S")

                ctrl_statuses: Dict[str, bool] = {}
                db_readings, mqtt_items, failed_ctrls = plc.poll_controllers(
                    controllers=controllers,
                    port=cfg["plc"]["controller_port"],
                    poll_timeout_seconds=poll_timeout,
                    throttler=throttler,
                    timezone_name=cfg["plc"]["timezone"],
                    read_timeout_seconds=read_timeout,
                    cycle_timeout_seconds=cycle_timeout,
                    ads_batch_size=ads_batch_size,
                    cycle_dt=slot_str,
                    controller_statuses_out=ctrl_statuses,
                )
                plc_tracker.process_poll_results(ctrl_statuses)

                if db_readings:
                    logger.info(
                        "Readings received: %d meters (failed_controllers=%d)",
                        len(db_readings),
                        failed_ctrls,
                        extra={"file_only": True},
                    )

                if mqtt_requested:
                    payload = {
                        "device_type": device_type["device_type"],
                        "data": {
                            "device_type": device_type["device_type"],
                            "items": mqtt_items,
                        },
                    }
                    mqtt_topic = cfg["mqtt"].get("topic") or device_type["mqtt_topic"]
                    if mqtt.publish(mqtt_topic, json.dumps(payload)):
                        logger.info("Published MQTT snapshot to %s", mqtt_topic, extra={"file_only": True})
                    gvl.sendMqttData = False

                if collection_due and db_readings:
                    try:
                        inserted, dups, conflicts = sqlite_store.save_readings(db_readings)
                        next_slot_dt = next_aligned_slot(max(datetime.now(tz), next_slot_dt), collection_interval)
                        next_str = next_slot_dt.strftime("%Y-%m-%d %H:%M:%S")
                        throttler.clear(logger, "collection_cycle", "Collection recovered")
                        throttler.clear(logger, "sqlite_write", "SQLite write recovered")
                        pending_count = sqlite_store.count_pending()
                        logger.info(
                            "PLC -> SQLite: %d records saved at %s (pending=%d, next=%s)",
                            len(db_readings),
                            slot_str,
                            pending_count,
                            next_str,
                            extra={"terminal": True},
                        )
                        logger.info(
                            "Saved to SQLite: inserted=%d, identical_dups=%d, conflicts=%d, total_pending=%d",
                            inserted,
                            dups,
                            conflicts,
                            pending_count,
                            extra={"file_only": True},
                        )
                    except Exception as exc:
                        logger.exception("SQLite write failed: %s", exc, extra={"file_only": True})
                        throttler.log_error(
                            logger,
                            "sqlite_write",
                            f"Collection failed: SQLite write error ({type(exc).__name__})",
                        )
                elif collection_due and not db_readings:
                    next_slot_dt = next_aligned_slot(max(datetime.now(tz), next_slot_dt), collection_interval)
                    if throttler.log_error(
                        logger,
                        "collection_cycle",
                        f"Collection failed at {slot_str}: no readings collected ({failed_ctrls} controller(s) unavailable)",
                    ):
                        threading.Thread(
                            target=sync_worker.record_alert,
                            args=(1, f"PLC collection failed: {failed_ctrls} controller(s) unavailable"),
                            daemon=True,
                        ).start()

            if (time.monotonic() - last_email_retry) >= email_retry_interval:
                last_email_retry = time.monotonic()
                email_manager.retry_pending_events()

            _handle_reset_meter_values(cfg, gvl.parameter_list[0]["controllers"])
            stop_event.wait(timeout=loop_sleep)
    finally:
        logger.info("Shutting down MQTT and MySQL sync worker...", extra={"file_only": True})
        mqtt.disconnect()
        stop_event.set()
        if sync_worker is not None:
            sync_worker.join(timeout=10.0)
        instance_lock.release()
        logger.info("Shutdown complete", extra={"file_only": True})

    return 0


if __name__ == "__main__":
    sys.exit(run())
