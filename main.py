"""Main entry point for lightbridge_Energy_Meters."""

from collections import deque
from datetime import datetime, timedelta
import json
import logging
import os
import signal
import sys
import threading
import time
from typing import Any, Deque, Dict, List, Optional
import uuid
from zoneinfo import ZoneInfo

import config_loader
from config_loader import (
    DEFAULT_CONFIG_PATH,
    DEFAULT_ENV_PATH,
    ConfigError,
)
from email_service import EmailAlertManager, get_missing_email_keys
from logger_setup import ErrorThrottler, setup_logging
import plc
from sqlite_store import (
    SQLiteStore,
    SingleInstanceError,
    SingleInstanceLock,
    check_electrical_plausibility,
)
from sync_worker import SyncWorker

logger = logging.getLogger(__name__)

# 1.7b / 1.7c: Keep GVL.resetMeterValues disabled until PLC-side behaviour is confirmed.
_PLC_RESET_BEHAVIOUR_CONFIRMED = False


def next_aligned_slot(now_dt: datetime, interval_seconds: float) -> datetime:
    """Return the next wall-clock-aligned slot (e.g. :00, :10, :20) in now_dt's timezone."""
    midnight = now_dt.replace(hour=0, minute=0, second=0, microsecond=0)
    elapsed = (now_dt - midnight).total_seconds()
    next_index = int(elapsed // interval_seconds) + 1
    return midnight + timedelta(seconds=next_index * interval_seconds)


def _handle_reset_meter_values(cfg: dict, controllers: list) -> None:
    """Write GVL.resetMeterValues only if explicitly enabled in config AND confirmed safe."""
    if not _PLC_RESET_BEHAVIOUR_CONFIRMED:
        return
    if cfg.get("mode") == "test" or not cfg["plc"]["enable_reset_meter_values"]:
        return
    dt = datetime.now(ZoneInfo(cfg["plc"]["timezone"]))
    should_reset = dt.minute in (6, 16, 26, 36, 46, 56) and dt.second < 30
    plc.write_reset_meter_values(controllers, cfg["plc"]["controller_port"], should_reset)


class ReadingsRetryBuffer:
    """Bounded in-memory + disk-spool buffer for datasets when SQLite is temporarily unavailable (1.1, A3)."""

    def __init__(self, spool_path: str, max_mem_batches: int = 50):
        self.spool_path = spool_path
        self._lock = threading.Lock()
        self._mem_queue: Deque[List[Dict[str, Any]]] = deque(maxlen=max_mem_batches)
        self._load_spool()

    def _load_spool(self) -> None:
        if not os.path.isfile(self.spool_path):
            return
        try:
            with open(self.spool_path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    batch = json.loads(line)
                    if isinstance(batch, list) and batch:
                        self._mem_queue.append(batch)
        except Exception as exc:
            logger.error("Failed to load readings spool %s: %s", self.spool_path, exc)

    def _rewrite_spool(self) -> None:
        parent = os.path.dirname(self.spool_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        if not self._mem_queue:
            if os.path.isfile(self.spool_path):
                try:
                    os.remove(self.spool_path)
                except OSError:
                    pass
            return
        tmp_path = f"{self.spool_path}.tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            for batch in self._mem_queue:
                f.write(json.dumps(batch) + "\n")
        os.replace(tmp_path, self.spool_path)

    def add_failed_batch(self, readings: List[Dict[str, Any]]) -> None:
        """Store a failed dataset with its original acquisition timestamps for later retry."""
        if not readings:
            return
        with self._lock:
            if len(self._mem_queue) == self._mem_queue.maxlen:
                # Overflow to disk spool before oldest is evicted from memory
                self._append_spool_line(readings)
            self._mem_queue.append([dict(r) for r in readings])
            self._rewrite_spool()

    def _append_spool_line(self, readings: List[Dict[str, Any]]) -> None:
        parent = os.path.dirname(self.spool_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        with open(self.spool_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(readings) + "\n")

    def pending_count(self) -> int:
        with self._lock:
            return len(self._mem_queue)

    def flush(self, sqlite_store: SQLiteStore) -> int:
        """Retry saving buffered datasets to SQLite in FIFO order without re-polling PLC."""
        flushed_rows = 0
        with self._lock:
            while self._mem_queue:
                batch = self._mem_queue[0]
                try:
                    sqlite_store.save_readings(batch)
                    self._mem_queue.popleft()
                    flushed_rows += len(batch)
                except Exception as exc:
                    logger.warning("Retry flush to SQLite failed (%s); %d batch(es) remain buffered", exc, len(self._mem_queue))
                    break
            self._rewrite_spool()
        return flushed_rows


class PLCEventRetryBuffer:
    """Persistent retry buffer for PLC disconnect/reconnect events when SQLite is unavailable (2.3)."""

    def __init__(self, spool_path: str):
        self.spool_path = spool_path
        self._lock = threading.Lock()
        self._queue: Deque[Dict[str, Any]] = deque()
        self._load_spool()

    def _load_spool(self) -> None:
        if not os.path.isfile(self.spool_path):
            return
        try:
            with open(self.spool_path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    item = json.loads(line)
                    if isinstance(item, dict):
                        self._queue.append(item)
        except Exception as exc:
            logger.error("Failed to load PLC event spool %s: %s", self.spool_path, exc)

    def _rewrite_spool(self) -> None:
        parent = os.path.dirname(self.spool_path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        if not self._queue:
            if os.path.isfile(self.spool_path):
                try:
                    os.remove(self.spool_path)
                except OSError:
                    pass
            return
        tmp_path = f"{self.spool_path}.tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            for item in self._queue:
                f.write(json.dumps(item) + "\n")
        os.replace(tmp_path, self.spool_path)

    def enqueue(self, op: Dict[str, Any]) -> None:
        with self._lock:
            self._queue.append(dict(op))
            self._rewrite_spool()

    def pending_count(self) -> int:
        with self._lock:
            return len(self._queue)

    def flush(self, sqlite_store: SQLiteStore) -> List[Dict[str, Any]]:
        """Persist queued disconnect/reconnect operations to SQLite in order. Returns persisted events."""
        persisted: List[Dict[str, Any]] = []
        with self._lock:
            while self._queue:
                op = self._queue[0]
                try:
                    action = op.get("action")
                    if action == "disconnect":
                        ev = sqlite_store.record_plc_disconnect(
                            op["plc_identifier"],
                            op["plc_name"],
                            disconnected_time=op["timestamp"],
                            event_uuid=op.get("event_uuid"),
                        )
                        persisted.append(ev)
                    elif action == "reconnect":
                        ev = sqlite_store.record_plc_reconnect(
                            op["plc_identifier"],
                            op["plc_name"],
                            reconnected_time=op["timestamp"],
                        )
                        if ev is not None:
                            persisted.append(ev)
                    self._queue.popleft()
                except Exception as exc:
                    logger.warning("PLC event retry flush failed (%s); %d event(s) remain buffered", exc, len(self._queue))
                    break
            self._rewrite_spool()
        return persisted


class PLCConnectionTracker:
    """Tracks per-PLC 4-state connectivity, time-based failure detection, DB persistence, and email alerts."""

    def __init__(
        self,
        controllers: list,
        sqlite_store: Optional[SQLiteStore],
        email_manager: EmailAlertManager,
        failure_threshold: int = 3,
        collection_interval_seconds: float = 600.0,
        disconnect_confirm_seconds: Optional[float] = None,
        timezone_name: str = "Asia/Kolkata",
        on_event_updated: Optional[Any] = None,
        event_retry_buffer: Optional[PLCEventRetryBuffer] = None,
    ):
        self.sqlite_store = sqlite_store
        self.email_manager = email_manager
        self.failure_threshold = max(1, int(failure_threshold))
        self.collection_interval_seconds = float(collection_interval_seconds)
        if disconnect_confirm_seconds is not None:
            self.disconnect_confirm_seconds = max(0.0, float(disconnect_confirm_seconds))
        else:
            self.disconnect_confirm_seconds = max(
                0.0, (self.failure_threshold - 1) * self.collection_interval_seconds * 0.8
            )
        self.tz = ZoneInfo(timezone_name)
        self.on_event_updated = on_event_updated
        self.event_retry_buffer = event_retry_buffer
        self._lock = threading.Lock()
        self._states: Dict[str, Dict[str, Any]] = {}
        for ctrl in controllers:
            net_id = ctrl["controller_net_id"]
            self._states[net_id] = {
                "plc_identifier": net_id,
                "plc_name": ctrl.get("controller_name", net_id),
                "status": "connected",
                "last_poll_state": plc.STATUS_CONNECTED,
                "consecutive_failures": 0,
                "first_failure_mono": None,
            }

    def reload_controllers(
        self,
        controllers: list,
        failure_threshold: Optional[int] = None,
        collection_interval_seconds: Optional[float] = None,
        disconnect_confirm_seconds: Optional[float] = None,
        timezone_name: Optional[str] = None,
    ) -> Dict[str, str]:
        """Update tracked controllers/settings while preserving existing alert state.

        Returns a mapping of {old_net_id: new_net_id} for controllers whose Net ID changed.
        """
        with self._lock:
            if failure_threshold is not None:
                self.failure_threshold = max(1, int(failure_threshold))
            if collection_interval_seconds is not None:
                self.collection_interval_seconds = float(collection_interval_seconds)
            if disconnect_confirm_seconds is not None:
                self.disconnect_confirm_seconds = max(0.0, float(disconnect_confirm_seconds))
            elif failure_threshold is not None or collection_interval_seconds is not None:
                self.disconnect_confirm_seconds = max(
                    0.0, (self.failure_threshold - 1) * self.collection_interval_seconds * 0.8
                )
            if timezone_name is not None:
                self.tz = ZoneInfo(timezone_name)

            by_name = {state["plc_name"]: state for state in self._states.values()}
            new_states: Dict[str, Dict[str, Any]] = {}
            net_id_changes: Dict[str, str] = {}

            for ctrl in controllers:
                net_id = ctrl["controller_net_id"]
                plc_name = ctrl.get("controller_name", net_id)
                if net_id in self._states:
                    state = self._states[net_id]
                    state["plc_name"] = plc_name
                    new_states[net_id] = state
                elif plc_name in by_name:
                    state = by_name[plc_name]
                    old_net_id = state["plc_identifier"]
                    state["plc_identifier"] = net_id
                    new_states[net_id] = state
                    if old_net_id != net_id:
                        net_id_changes[old_net_id] = net_id
                else:
                    new_states[net_id] = {
                        "plc_identifier": net_id,
                        "plc_name": plc_name,
                        "status": "connected",
                        "last_poll_state": plc.STATUS_CONNECTED,
                        "consecutive_failures": 0,
                        "first_failure_mono": None,
                    }

            self._states = new_states
            return net_id_changes

    def _now_str(self) -> str:
        return datetime.now(self.tz).strftime("%Y-%m-%d %H:%M:%S")

    def flush_pending_events(self) -> None:
        """Retry persisting any buffered disconnect/reconnect events to SQLite (2.3)."""
        if self.sqlite_store is None or self.event_retry_buffer is None:
            return
        if self.event_retry_buffer.pending_count() == 0:
            return
        persisted = self.event_retry_buffer.flush(self.sqlite_store)
        if persisted:
            if self.on_event_updated is not None:
                self.on_event_updated()
            for ev in persisted:
                self.email_manager.dispatch_event(ev)

    def reconcile_startup(self, startup_statuses: Dict[str, bool]) -> None:
        """Reconcile startup PLC probe results with persisted DB events without duplicate emails."""
        now_str = self._now_str()
        with self._lock:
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
                    state["last_poll_state"] = plc.STATUS_DISCONNECTED
                    state["consecutive_failures"] = self.failure_threshold
                    state["first_failure_mono"] = time.monotonic()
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
                        if not int(open_event.get("disconnection_email_sent") or 0):
                            logger.info(
                                "Startup PLC %s (%s) still disconnected; queuing pending disconnection email",
                                plc_name,
                                net_id,
                                extra={"file_only": True},
                            )
                            self.email_manager.dispatch_event(open_event)
                        else:
                            logger.info(
                                "Startup PLC %s (%s) still disconnected; skipping duplicate alert (already sent)",
                                plc_name,
                                net_id,
                                extra={"file_only": True},
                            )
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
                    state["last_poll_state"] = plc.STATUS_CONNECTED
                    state["consecutive_failures"] = 0
                    state["first_failure_mono"] = None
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
        ev_uuid = str(uuid.uuid4())
        event: Optional[Dict[str, Any]] = None
        if self.sqlite_store is not None:
            try:
                event = self.sqlite_store.record_plc_disconnect(
                    net_id, plc_name, disconnected_time=now_str, event_uuid=ev_uuid
                )
                logger.info(
                    "DB recorded PLC disconnect: event id=%s uuid=%s (%s)",
                    event.get("id"),
                    event.get("event_uuid"),
                    plc_name,
                    extra={"file_only": True},
                )
                if self.on_event_updated is not None:
                    self.on_event_updated()
            except Exception as exc:
                logger.error("DB write failed recording PLC disconnect for %s: %s", plc_name, exc)

        if event is None:
            if self.event_retry_buffer is not None:
                self.event_retry_buffer.enqueue(
                    {
                        "action": "disconnect",
                        "plc_identifier": net_id,
                        "plc_name": plc_name,
                        "timestamp": now_str,
                        "event_uuid": ev_uuid,
                    }
                )
            event = {
                "id": None,
                "event_uuid": ev_uuid,
                "plc_identifier": net_id,
                "plc_name": plc_name,
                "status": "disconnected",
                "disconnected_time": now_str,
                "reconnected_time": None,
                "disconnection_email_sent": 0,
                "reconnection_email_sent": 0,
            }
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
                        "DB recorded PLC reconnect: event id=%s uuid=%s (%s)",
                        event.get("id"),
                        event.get("event_uuid"),
                        plc_name,
                        extra={"file_only": True},
                    )
                    if self.on_event_updated is not None:
                        self.on_event_updated()
            except Exception as exc:
                logger.error("DB write failed recording PLC reconnect for %s: %s", plc_name, exc)

        if event is None:
            # 2.3a / 2.3b: Keep and retry reconnection event even if SQLite write failed
            if self.event_retry_buffer is not None:
                self.event_retry_buffer.enqueue(
                    {
                        "action": "reconnect",
                        "plc_identifier": net_id,
                        "plc_name": plc_name,
                        "timestamp": now_str,
                    }
                )
            if fallback_event is not None:
                event = dict(fallback_event)
                event["status"] = "connected"
                event["reconnected_time"] = now_str
        return event

    def process_poll_results(
        self,
        poll_statuses: Dict[str, Any],
        is_scheduled_cycle: bool = True,
    ) -> None:
        """Update per-PLC 4-state connectivity from a poll cycle.

        - Measurement failures (STATUS_CONNECTED_INCOMPLETE) never trigger disconnect alerts (2.4b).
        - Failure detection is time-based / scheduled-cycle-based, independent of MQTT burst frequency (2.4c).
        """
        now_str = self._now_str()
        now_mono = time.monotonic()
        min_outage_seconds = self.disconnect_confirm_seconds

        with self._lock:
            for net_id, raw_status in poll_statuses.items():
                state = self._states.get(net_id)
                if state is None:
                    continue
                plc_name = state["plc_name"]

                # Normalize bool if legacy caller passes bool
                if isinstance(raw_status, bool):
                    poll_state = plc.STATUS_CONNECTED if raw_status else plc.STATUS_DISCONNECTED
                else:
                    poll_state = str(raw_status)

                state["last_poll_state"] = poll_state

                if poll_state in (plc.STATUS_CONNECTED, plc.STATUS_CONNECTED_INCOMPLETE):
                    state["consecutive_failures"] = 0
                    state["first_failure_mono"] = None
                    if state["status"] == "disconnected":
                        state["status"] = "connected"
                        event = self._record_reconnect(state, now_str)
                        logger.info(
                            "PLC state change: %s (%s) disconnected -> %s at %s",
                            plc_name,
                            net_id,
                            poll_state,
                            now_str,
                            extra={"terminal": True},
                        )
                        if event is not None:
                            self.email_manager.dispatch_event(event)
                elif poll_state == plc.STATUS_NOT_POLLED_TIMEOUT:
                    # Do not count skipped poll due to cycle timeout as a confirmed disconnect
                    logger.warning(
                        "PLC %s (%s) not polled due to acquisition cycle timeout",
                        plc_name,
                        net_id,
                        extra={"file_only": True},
                    )
                elif poll_state == plc.STATUS_DISCONNECTED:
                    if not is_scheduled_cycle:
                        # 2.4c: Ignore ad-hoc MQTT polls for disconnect counting
                        continue
                    if state["first_failure_mono"] is None:
                        state["first_failure_mono"] = now_mono
                    state["consecutive_failures"] += 1
                    elapsed_outage = now_mono - state["first_failure_mono"]
                    if (
                        state["status"] == "connected"
                        and state["consecutive_failures"] >= self.failure_threshold
                        and elapsed_outage >= min_outage_seconds
                    ):
                        state["status"] = "disconnected"
                        event = self._record_disconnect(state, now_str)
                        logger.warning(
                            "PLC state change: %s (%s) connected -> disconnected at %s (failures=%d, outage=%.0fs)",
                            plc_name,
                            net_id,
                            now_str,
                            state["consecutive_failures"],
                            elapsed_outage,
                            extra={"terminal": True},
                        )
                        self.email_manager.dispatch_event(event)


_PLC_INTERVAL_KEYS = (
    "collection_interval_seconds",
    "plc_read_timeout_seconds",
    "plc_poll_timeout_seconds",
    "plc_cycle_timeout_seconds",
    "plc_ads_batch_size",
    "plc_health_check_interval_seconds",
)


def _plc_settings_snapshot(cfg: Dict[str, Any]) -> tuple:
    plc_cfg = dict(cfg.get("plc", {}))
    intervals = cfg.get("intervals", {})
    plc_intervals = {k: intervals[k] for k in _PLC_INTERVAL_KEYS if k in intervals}
    return plc_cfg, plc_intervals


class PLCConfigWatcher:
    """Watches .env and config.json for changes and reloads PLC settings safely."""

    def __init__(
        self,
        env_path: str = DEFAULT_ENV_PATH,
        config_path: str = DEFAULT_CONFIG_PATH,
    ):
        self.env_path = env_path
        self.config_path = config_path
        self._last_sig = self._read_signature()

    def _file_sig(self, path: str) -> Optional[tuple]:
        try:
            st = os.stat(path)
            return (st.st_mtime_ns, st.st_size)
        except OSError:
            return None

    def _read_signature(self) -> tuple:
        return (self._file_sig(self.env_path), self._file_sig(self.config_path))

    def check_and_reload(self, current_cfg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Return a newly validated config dict if PLC settings changed, or None.

        On transient I/O errors or validation errors (e.g. half-saved file), logs a clear
        error and returns None so the caller keeps the last valid settings.
        """
        sig = self._read_signature()
        if sig == self._last_sig:
            return None
        if sig[0] is None or sig[1] is None:
            logger.warning(
                "Config file temporarily unavailable during reload check; keeping last valid PLC settings",
                extra={"file_only": True},
            )
            return None

        try:
            new_cfg = config_loader.load_and_validate_config(self.env_path, self.config_path)
        except ConfigError as exc:
            self._last_sig = sig
            logger.error(
                "Invalid config on reload (keeping last valid PLC settings): %s",
                exc,
                extra={"terminal": True},
            )
            return None
        except OSError as exc:
            logger.warning(
                "Failed reading config during reload (keeping last valid PLC settings): %s",
                exc,
                extra={"file_only": True},
            )
            return None

        self._last_sig = sig
        if _plc_settings_snapshot(new_cfg) == _plc_settings_snapshot(current_cfg):
            return None
        return new_cfg


def _write_heartbeat(heartbeat_path: str, payload: Dict[str, Any]) -> None:
    try:
        tmp = f"{heartbeat_path}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(payload, f)
        os.replace(tmp, heartbeat_path)
    except OSError:
        pass


def run() -> int:
    try:
        cfg = config_loader.load_and_validate_config()
    except ConfigError as exc:
        print(f"STARTUP CONFIG ERROR: {exc}", file=sys.stderr)
        return 1

    import gvl
    import mqtt_service as mqtt

    setup_logging(cfg["logging"])
    throttler = ErrorThrottler(cooldown_seconds=cfg["logging"]["error_cooldown_seconds"])

    instance_lock = SingleInstanceLock(cfg["sqlite"]["path"])
    try:
        instance_lock.acquire()
    except SingleInstanceError as exc:
        logger.error("%s; exiting to prevent duplicate DB access", exc, extra={"terminal": True})
        return 1

    stop_event = threading.Event()
    sync_worker: Optional[SyncWorker] = None
    email_manager: Optional[EmailAlertManager] = None
    sqlite_store: Optional[SQLiteStore] = None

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

        gvl.controller_port = cfg["plc"]["controller_port"]
        gvl.mqtt_broker_details = cfg["mqtt"]

        missing_email_keys = get_missing_email_keys(cfg.get("email"))
        if missing_email_keys:
            logger.warning(
                "Email config missing key(s): %s (email alerts will stay pending until configured)",
                ", ".join(missing_email_keys),
                extra={"terminal": True},
            )

        def _signal_handler(signum, _frame):
            logger.info("Received signal %s; initiating clean shutdown...", signum, extra={"file_only": True})
            stop_event.set()

        signal.signal(signal.SIGINT, _signal_handler)
        signal.signal(signal.SIGTERM, _signal_handler)

        sqlite_store = SQLiteStore(cfg["sqlite"]["path"], timezone_name=cfg["plc"]["timezone"])
        readings_retry_buf = ReadingsRetryBuffer(f"{cfg['sqlite']['path']}.spool_readings.jsonl")
        plc_event_retry_buf = PLCEventRetryBuffer(f"{cfg['sqlite']['path']}.spool_events.jsonl")
        heartbeat_path = f"{cfg['sqlite']['path']}.heartbeat.json"

        pending_at_startup = sqlite_store.count_pending()
        if pending_at_startup > 0:
            logger.info(
                "Found %d pending readings in SQLite from previous run",
                pending_at_startup,
                extra={"file_only": True},
            )

        def _create_sync_worker() -> SyncWorker:
            w = SyncWorker(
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
            w.start()
            return w

        sync_worker = _create_sync_worker()

        email_manager = EmailAlertManager(
            email_cfg=cfg["email"],
            sqlite_store=sqlite_store,
            stop_event=stop_event,
            mode=cfg["mode"],
            timezone_name=cfg["plc"]["timezone"],
            site_name=cfg["plc"].get("site_name", "Lightbridge"),
            on_event_updated=sync_worker.sync_plc_events_async,
        )
        email_manager.start()

        plc_tracker = PLCConnectionTracker(
            controllers=gvl.parameter_list[0]["controllers"],
            sqlite_store=sqlite_store,
            email_manager=email_manager,
            failure_threshold=cfg["plc"]["disconnect_failure_threshold"],
            collection_interval_seconds=cfg["intervals"]["collection_interval_seconds"],
            disconnect_confirm_seconds=cfg["plc"].get("disconnect_confirm_seconds"),
            timezone_name=cfg["plc"]["timezone"],
            on_event_updated=sync_worker.sync_plc_events_async,
            event_retry_buffer=plc_event_retry_buf,
        )

        # Flush any spooled data from a prior crash
        readings_retry_buf.flush(sqlite_store)
        plc_tracker.flush_pending_events()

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
        plc_health_interval = cfg["intervals"].get("plc_health_check_interval_seconds", 30.0)
        email_retry_interval = cfg["email"]["retry_interval_seconds"]
        last_email_retry = time.monotonic()
        last_plc_health_check = time.monotonic()
        last_metrics_check = 0.0
        last_kwh_by_meter: Dict[str, float] = {}
        var_alert_incidents: Dict[str, str] = {}
        plc_config_watcher = PLCConfigWatcher()

        next_slot_dt = next_aligned_slot(datetime.now(tz), collection_interval)
        logger.info(
            "Clock-aligned PLC collection scheduled at %s",
            next_slot_dt.strftime("%Y-%m-%d %H:%M:%S"),
            extra={"terminal": True},
        )

        while not stop_event.is_set():
            try:
                reloaded_cfg = plc_config_watcher.check_and_reload(cfg)
                if reloaded_cfg is not None:
                    gvl.apply_controller_net_ids(reloaded_cfg["plc"]["controllers"])
                    gvl.controller_port = reloaded_cfg["plc"]["controller_port"]
                    cfg["plc"] = reloaded_cfg["plc"]
                    for k in _PLC_INTERVAL_KEYS:
                        if k in reloaded_cfg["intervals"]:
                            cfg["intervals"][k] = reloaded_cfg["intervals"][k]
                    tz = ZoneInfo(cfg["plc"]["timezone"])
                    collection_interval = cfg["intervals"]["collection_interval_seconds"]
                    read_timeout = cfg["intervals"]["plc_read_timeout_seconds"]
                    poll_timeout = cfg["intervals"]["plc_poll_timeout_seconds"]
                    cycle_timeout = cfg["intervals"]["plc_cycle_timeout_seconds"]
                    ads_batch_size = cfg["intervals"]["plc_ads_batch_size"]
                    plc_health_interval = cfg["intervals"].get("plc_health_check_interval_seconds", 30.0)

                    net_id_changes = plc_tracker.reload_controllers(
                        controllers=gvl.parameter_list[0]["controllers"],
                        failure_threshold=cfg["plc"]["disconnect_failure_threshold"],
                        collection_interval_seconds=collection_interval,
                        disconnect_confirm_seconds=cfg["plc"].get("disconnect_confirm_seconds"),
                        timezone_name=cfg["plc"]["timezone"],
                    )
                    for old_nid, new_nid in net_id_changes.items():
                        if old_nid in var_alert_incidents:
                            var_alert_incidents[new_nid] = var_alert_incidents.pop(old_nid)

                    logger.info(
                        "Reloaded PLC settings (port=%s, controllers=%s)",
                        cfg["plc"]["controller_port"],
                        ", ".join(f"{k}={v}" for k, v in cfg["plc"]["controllers"].items()),
                        extra={"terminal": True},
                    )
                    last_plc_health_check = 0.0

                # Retry any buffered SQLite writes first (independent of acquisition slot)
                if readings_retry_buf.pending_count() > 0:
                    flushed = readings_retry_buf.flush(sqlite_store)
                    if flushed > 0:
                        throttler.clear(logger, "sqlite_write", "SQLite write recovered")
                        logger.info("Flushed %d buffered readings to SQLite", flushed, extra={"terminal": True})
                plc_tracker.flush_pending_events()

                now_dt = datetime.now(tz)
                collection_due = now_dt >= next_slot_dt
                mqtt_requested = mqtt.consume_send_request()

                if collection_due or mqtt_requested:
                    device_type = gvl.parameter_list[0]
                    controllers = device_type["controllers"]
                    slot_str = (
                        next_slot_dt.strftime("%Y-%m-%d %H:%M:%S")
                        if collection_due
                        else now_dt.strftime("%Y-%m-%d %H:%M:%S")
                    )
                    # Always advance next_slot_dt on scheduled acquisition so storage retries never shift/backdate (1.1c/1.1d)
                    if collection_due:
                        next_slot_dt = next_aligned_slot(max(now_dt, next_slot_dt), collection_interval)

                    ctrl_statuses: Dict[str, Any] = {}
                    acq_report: Dict[str, Any] = {}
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
                        acquisition_report_out=acq_report,
                    )
                    plc_tracker.process_poll_results(ctrl_statuses, is_scheduled_cycle=collection_due)
                    last_plc_health_check = time.monotonic()

                    # Send instant email when a connected PLC has missing or skipped variables
                    for nid, vinfo in acq_report.get("missing_vars_by_ctrl", {}).items():
                        c_status = vinfo.get("status")
                        m_vars = vinfo.get("missing_vars") or []
                        c_name = vinfo.get("ctrl_name", nid)
                        if c_status == plc.STATUS_CONNECTED_INCOMPLETE and m_vars:
                            if nid not in var_alert_incidents:
                                var_alert_incidents[nid] = str(uuid.uuid4())
                                email_manager.dispatch_variable_alert(
                                    plc_id=nid,
                                    plc_name=c_name,
                                    missing_vars=m_vars,
                                    event_time=slot_str,
                                    resolved=False,
                                    incident_id=var_alert_incidents[nid],
                                )
                        elif c_status == plc.STATUS_CONNECTED and nid in var_alert_incidents:
                            inc_id = var_alert_incidents.pop(nid)
                            email_manager.dispatch_variable_alert(
                                plc_id=nid,
                                plc_name=c_name,
                                missing_vars=[],
                                event_time=slot_str,
                                resolved=True,
                                incident_id=inc_id,
                            )

                    if acq_report.get("is_incomplete"):
                        inc_msg = (
                            f"Incomplete acquisition at {slot_str}: failed_controllers={failed_ctrls}, "
                            f"partial_meters={acq_report.get('partial_meters', 0)}, "
                            f"failed_meters={acq_report.get('failed_meters', 0)}"
                        )
                        if throttler.log_error(logger, "incomplete_acquisition", inc_msg, level=logging.WARNING):
                            sync_worker.record_alert(1, inc_msg, source="plc_acquisition")

                    # 1.3c: Electrical plausibility checks (flag only, never modify)
                    for row in db_readings:
                        mid = str(row.get("meter_id", ""))
                        plaus_warnings = check_electrical_plausibility(row, prev_kwh=last_kwh_by_meter.get(mid))
                        if row.get("kwh") is not None:
                            try:
                                last_kwh_by_meter[mid] = float(row["kwh"])
                            except (TypeError, ValueError):
                                pass
                        if plaus_warnings:
                            wmsg = f"Plausibility warning on {mid} at {slot_str}: {'; '.join(plaus_warnings)}"
                            if throttler.log_error(logger, f"plaus_{mid}", wmsg, level=logging.WARNING):
                                sync_worker.record_alert(2, wmsg, source="plausibility")

                    if mqtt_requested:
                        payload = {
                            "device_type": device_type["device_type"],
                            "data": {
                                "device_type": device_type["device_type"],
                                "items": mqtt_items,
                            },
                        }
                        mqtt_topic = cfg["mqtt"].get("topic") or device_type["mqtt_topic"]
                        if mqtt.publish(mqtt_topic, json.dumps(payload), snapshot_ts=time.monotonic()):
                            logger.info("Published MQTT snapshot to %s", mqtt_topic, extra={"file_only": True})

                    if collection_due and db_readings:
                        try:
                            inserted, dups, conflicts = sqlite_store.save_readings(db_readings)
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
                            # 1.1a / 1.1b / A3: Preserve original dataset & timestamp in retry buffer
                            readings_retry_buf.add_failed_batch(db_readings)
                            logger.exception("SQLite write failed (buffered %d rows): %s", len(db_readings), exc, extra={"file_only": True})
                            if throttler.log_error(
                                logger,
                                "sqlite_write",
                                f"SQLite write failed ({type(exc).__name__}); {len(db_readings)} rows buffered for retry",
                            ):
                                sync_worker.record_alert(
                                    1,
                                    f"SQLite write failed ({type(exc).__name__}); dataset buffered",
                                    source="sqlite_store",
                                )
                    elif collection_due and not db_readings:
                        if throttler.log_error(
                            logger,
                            "collection_cycle",
                            f"Collection failed at {slot_str}: no readings collected ({failed_ctrls} controller(s) unavailable)",
                        ):
                            sync_worker.record_alert(
                                1,
                                f"PLC collection failed: {failed_ctrls} controller(s) unavailable",
                                source="plc_acquisition",
                            )

                if (time.monotonic() - last_email_retry) >= email_retry_interval:
                    last_email_retry = time.monotonic()
                    email_manager.retry_pending_events()

                # Fast background PLC connectivity probe (detects disconnect/reconnect within ~30s)
                if (time.monotonic() - last_plc_health_check) >= plc_health_interval:
                    last_plc_health_check = time.monotonic()
                    probe_statuses = plc.check_controllers_status(timeout_seconds=read_timeout)
                    plc_tracker.process_poll_results(
                        {
                            nid: (plc.STATUS_CONNECTED if ok else plc.STATUS_DISCONNECTED)
                            for nid, ok in probe_statuses.items()
                        },
                        is_scheduled_cycle=True,
                    )

                # 1.6b / 1.6c / 3d: Supervise workers, monitor storage/disk, write heartbeat
                now_mono = time.monotonic()
                if (now_mono - last_metrics_check) >= 30.0:
                    last_metrics_check = now_mono
                    if not sync_worker.is_healthy():
                        logger.error("SyncWorker died or hung; restarting worker", extra={"terminal": True})
                        sync_worker.stop()
                        sync_worker.record_alert(1, "SyncWorker restarted after crash/hang", source="supervisor")
                        sync_worker = _create_sync_worker()
                        email_manager.on_event_updated = sync_worker.sync_plc_events_async
                        plc_tracker.on_event_updated = sync_worker.sync_plc_events_async
                    if not email_manager.is_alive():
                        logger.error("EmailAlertManager worker died; restarting", extra={"terminal": True})
                        sync_worker.record_alert(1, "EmailAlertManager restarted after crash", source="supervisor")
                        email_manager.start()
                    mqtt.check_health(throttler=throttler)

                    metrics = sqlite_store.get_storage_metrics()
                    if metrics["free_disk_mb"] < 100.0:
                        msg = f"Low disk space: {metrics['free_disk_mb']} MB free"
                        if throttler.log_error(logger, "low_disk_space", msg):
                            sync_worker.record_alert(1, msg, source="disk_monitor")
                    if metrics["backlog_age_seconds"] > 7200.0:
                        msg = f"High SQLite sync backlog age: {int(metrics['backlog_age_seconds'])}s (pending={metrics['pending_count']})"
                        if throttler.log_error(logger, "high_backlog_age", msg, level=logging.WARNING):
                            sync_worker.record_alert(2, msg, source="backlog_monitor")

                    _write_heartbeat(
                        heartbeat_path,
                        {
                            "pid": os.getpid(),
                            "timestamp": datetime.now(tz).strftime("%Y-%m-%d %H:%M:%S"),
                            "sync_worker_alive": sync_worker.is_alive(),
                            "email_worker_alive": email_manager.is_alive(),
                            "mqtt_connected": mqtt.is_connected(),
                            "buffered_readings_batches": readings_retry_buf.pending_count(),
                            "buffered_plc_events": plc_event_retry_buf.pending_count(),
                            **metrics,
                        },
                    )

                _handle_reset_meter_values(cfg, gvl.parameter_list[0]["controllers"])
            except Exception as loop_exc:
                # 1.6a: Never let an unexpected exception kill the main acquisition loop
                logger.exception("Unexpected error in main loop: %s", loop_exc, extra={"file_only": True})
                throttler.log_error(
                    logger,
                    "main_loop_unexpected",
                    f"Unexpected main loop error ({type(loop_exc).__name__}): {loop_exc}",
                )
                if sync_worker is not None:
                    try:
                        sync_worker.record_alert(1, f"Main loop recovered from {type(loop_exc).__name__}", source="main_loop")
                    except Exception:
                        pass

            stop_event.wait(timeout=loop_sleep)
    finally:
        logger.info("Shutting down gracefully...", extra={"file_only": True})
        stop_event.set()
        if sqlite_store is not None:
            try:
                readings_retry_buf.flush(sqlite_store)
                plc_tracker.flush_pending_events()
            except Exception:
                pass
        mqtt.disconnect()
        if email_manager is not None:
            email_manager.wait_all(timeout=5.0)
        if sync_worker is not None:
            sync_worker.join(timeout=10.0)
        if sqlite_store is not None:
            sqlite_store.close()
        instance_lock.release()
        logger.info("Shutdown complete", extra={"file_only": True})

    return 0


if __name__ == "__main__":
    sys.exit(run())
