"""Main entry point for lightbridge_Energy_Meters."""

from datetime import datetime, timedelta
import json
import logging
import signal
import sys
import threading
from zoneinfo import ZoneInfo

from config_loader import ConfigError, load_and_validate_config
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

        # Non-blocking startup checks for PLC and MQTT
        plc.check_controller_availability(timeout_seconds=cfg["intervals"]["plc_read_timeout_seconds"])
        mqtt.connect(cfg["mqtt"], throttler=throttler)

        tz = ZoneInfo(cfg["plc"]["timezone"])
        collection_interval = cfg["intervals"]["collection_interval_seconds"]
        loop_sleep = cfg["intervals"]["loop_sleep_seconds"]
        read_timeout = cfg["intervals"]["plc_read_timeout_seconds"]
        poll_timeout = cfg["intervals"]["plc_poll_timeout_seconds"]
        cycle_timeout = cfg["intervals"]["plc_cycle_timeout_seconds"]
        ads_batch_size = cfg["intervals"]["plc_ads_batch_size"]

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
                )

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
