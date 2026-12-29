"""Main entry point for lightbridge_Energy_Meters."""

from datetime import datetime, timedelta
import json
import logging
import signal
import sys
import threading
import time
from zoneinfo import ZoneInfo

from config_loader import ConfigError, load_and_validate_config
from logger_setup import ErrorThrottler, setup_logging
from sqlite_store import SQLiteStore
from sync_worker import SyncWorker

logger = logging.getLogger(__name__)


def _handle_reset_meter_values(cfg: dict, controllers: list) -> None:
    """Write GVL.resetMeterValues only if explicitly enabled in config."""
    if not cfg["plc"]["enable_reset_meter_values"]:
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

    logger.info(
        "Starting lightbridge_Energy_Meters (PLC->SQLite=%sm/%ss, SQLite->MySQL=%sm/%ss)",
        int(cfg["intervals"]["collection_interval_seconds"] // 60),
        int(cfg["intervals"]["collection_interval_seconds"]),
        int(cfg["intervals"]["sync_interval_seconds"] // 60),
        int(cfg["intervals"]["sync_interval_seconds"]),
        extra={"terminal": True},
    )
    logger.info(
        "Config loaded | mysql=%s:%s/%s table=%s | sqlite=%s | collection_interval=%ss | sync_interval=%ss | reset_meter_values=%s",
        cfg["mysql"]["host"],
        cfg["mysql"]["port"],
        cfg["mysql"]["database"],
        cfg["mysql"]["table"],
        cfg["sqlite"]["path"],
        int(cfg["intervals"]["collection_interval_seconds"]),
        int(cfg["intervals"]["sync_interval_seconds"]),
        cfg["plc"]["enable_reset_meter_values"],
        extra={"file_only": True},
    )

    gvl.controller_port = cfg["plc"]["controller_port"]
    gvl.mqtt_broker_details = cfg["mqtt"]

    stop_event = threading.Event()

    def _signal_handler(signum, _frame):
        logger.info("Received signal %s; initiating clean shutdown...", signum, extra={"file_only": True})
        stop_event.set()

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    sqlite_store = SQLiteStore(cfg["sqlite"]["path"], timezone_name=cfg["plc"]["timezone"])
    pending_at_startup = sqlite_store.count_pending()
    if pending_at_startup > 0:
        logger.info("Found %d pending readings in SQLite from previous run", pending_at_startup, extra={"file_only": True})

    sync_worker = SyncWorker(
        sqlite_store=sqlite_store,
        mysql_cfg=cfg["mysql"],
        sync_interval_seconds=cfg["intervals"]["sync_interval_seconds"],
        batch_size=cfg["intervals"]["sync_batch_size"],
        timezone_name=cfg["plc"]["timezone"],
        throttler=throttler,
        stop_event=stop_event,
    )
    sync_worker.start()

    # Non-blocking startup checks for PLC and MQTT
    plc.check_controller_availability(timeout_seconds=cfg["intervals"]["plc_poll_timeout_seconds"])
    mqtt.connect(cfg["mqtt"], throttler=throttler)

    last_collection_time = None
    collection_interval = cfg["intervals"]["collection_interval_seconds"]
    loop_sleep = cfg["intervals"]["loop_sleep_seconds"]
    poll_timeout = cfg["intervals"]["plc_poll_timeout_seconds"]
    mqtt_retry = cfg["intervals"]["mqtt_retry_seconds"]

    try:
        while not stop_event.is_set():
            mqtt.ensure_connected(cfg["mqtt"], retry_seconds=mqtt_retry, throttler=throttler)

            now = time.monotonic()
            collection_due = (
                last_collection_time is None
                or (now - last_collection_time) >= collection_interval
            )
            mqtt_requested = bool(gvl.sendMqttData)

            if collection_due or mqtt_requested:
                device_type = gvl.parameter_list[0]
                controllers = device_type["controllers"]

                db_readings, mqtt_items, failed_ctrls = plc.poll_controllers(
                    controllers=controllers,
                    port=cfg["plc"]["controller_port"],
                    poll_timeout_seconds=poll_timeout,
                    throttler=throttler,
                    timezone_name=cfg["plc"]["timezone"],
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
                    if mqtt.publish(device_type["mqtt_topic"], json.dumps(payload)):
                        logger.info("Published MQTT snapshot to %s", device_type["mqtt_topic"], extra={"file_only": True})
                    gvl.sendMqttData = False

                if collection_due and db_readings:
                    try:
                        inserted, dups, conflicts = sqlite_store.save_readings(db_readings)
                        # Advance last_collection_time ONLY after SQLite write succeeds
                        last_collection_time = now
                        next_dt = (
                            datetime.now(ZoneInfo(cfg["plc"]["timezone"]))
                            + timedelta(seconds=collection_interval)
                        ).strftime("%Y-%m-%d %H:%M:%S")
                        throttler.clear(logger, "collection_cycle", "Collection recovered")
                        throttler.clear(logger, "sqlite_write", "SQLite write recovered")
                        pending_count = sqlite_store.count_pending()
                        logger.info(
                            "PLC -> SQLite: %d records saved (pending=%d, next=%s)",
                            len(db_readings),
                            pending_count,
                            next_dt,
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
                        # Do NOT advance last_collection_time; retry on next loop
                        logger.exception("SQLite write failed: %s", exc, extra={"file_only": True})
                        throttler.log_error(
                            logger,
                            "sqlite_write",
                            f"Collection failed: SQLite write error ({type(exc).__name__})",
                        )
                elif collection_due and not db_readings:
                    if throttler.log_error(
                        logger,
                        "collection_cycle",
                        f"Collection failed: no readings collected ({failed_ctrls} controller(s) unavailable)",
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
        sync_worker.join(timeout=10.0)
        logger.info("Shutdown complete", extra={"file_only": True})

    return 0


if __name__ == "__main__":
    sys.exit(run())
