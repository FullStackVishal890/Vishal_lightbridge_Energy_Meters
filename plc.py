"""PLC (Beckhoff TwinCAT ADS) read-only polling with bounded timeouts, partial retention, and 4-state classification."""

from datetime import datetime
import logging
import math
import threading
import time
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import pyads

import gvl
from logger_setup import ErrorThrottler

logger = logging.getLogger(__name__)

# Four-state PLC connectivity classification (2.4a)
STATUS_CONNECTED = "connected"
STATUS_DISCONNECTED = "disconnected"
STATUS_CONNECTED_INCOMPLETE = "connected_incomplete_data"
STATUS_NOT_POLLED_TIMEOUT = "not_polled_timeout"

# Per-controller guard to prevent stuck ADS threads from piling up across cycles (1.4a)
_IN_FLIGHT_LOCK = threading.Lock()
_IN_FLIGHT_CONTROLLERS: set = set()


def _is_valid_numeric(val: Any) -> bool:
    """Return True only if val is a finite int/float (rejects bool, None, and ADS error strings)."""
    if val is None or isinstance(val, bool):
        return False
    if not isinstance(val, (int, float)):
        return False
    return math.isfinite(float(val))


def _probe_single_controller(net_id: str, port: int, timeout_seconds: float, result_out: Dict[str, bool]) -> None:
    conn = None
    try:
        conn = pyads.Connection(net_id, port)
        if hasattr(conn, "set_timeout"):
            conn.set_timeout(int(timeout_seconds * 1000))
        conn.open()
        available = conn.read_by_name("GVL.controller_available", pyads.PLCTYPE_BOOL)
        logger.info("Controller %s available=%s", net_id, available, extra={"file_only": True})
        result_out[net_id] = True
    except Exception as exc:
        logger.warning("Controller %s unavailable at startup: %s", net_id, exc, extra={"file_only": True})
        result_out[net_id] = False
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def check_controllers_status(timeout_seconds: float = 2.0) -> Dict[str, bool]:
    """Probe controllers concurrently with a wall-clock timeout and return {net_id: connected}."""
    controllers = gvl.parameter_list[0]["controllers"]
    statuses: Dict[str, bool] = {}
    threads: List[Tuple[str, str, threading.Thread]] = []

    for controller in controllers:
        net_id = controller["controller_net_id"]
        name = controller.get("controller_name", net_id)
        t = threading.Thread(
            target=_probe_single_controller,
            args=(net_id, gvl.controller_port, timeout_seconds, statuses),
            name=f"plc-probe-{name}",
            daemon=True,
        )
        threads.append((net_id, name, t))
        t.start()

    deadline = time.monotonic() + max(0.5, float(timeout_seconds) + 0.5)
    for net_id, name, t in threads:
        remaining = max(0.05, deadline - time.monotonic())
        t.join(timeout=remaining)
        if net_id not in statuses:
            statuses[net_id] = False

    connected = sum(1 for v in statuses.values() if v)
    unavailable = [name for net_id, name, _ in threads if not statuses.get(net_id, False)]
    total = len(controllers)
    if unavailable:
        logger.warning(
            "Controllers: %d/%d connected; unavailable: %s",
            connected,
            total,
            ", ".join(unavailable),
            extra={"terminal": True},
        )
    else:
        logger.info(
            "Controllers: %d/%d connected",
            connected,
            total,
            extra={"terminal": True},
        )
    return statuses


def _read_controller_batch(
    plc_obj: Any,
    items: List[Dict[str, Any]],
    ads_batch_size: int,
    ctrl_start: float,
    poll_timeout_seconds: float,
) -> Tuple[Optional[Dict[str, Any]], bool]:
    """Attempt ADS sum-read via read_list_by_name in bounded chunks.

    Keeps all successfully read chunks even if a later chunk fails or times out (1.4b).
    Returns (results_dict_or_None_if_unsupported, had_timeout_or_error).
    """
    if not hasattr(plc_obj, "read_list_by_name"):
        return None, False

    all_vars: List[str] = []
    for item in items:
        for param in item.get("parameters", []):
            all_vars.append(f"GVL.{param['PLCVariableName']}")

    if not all_vars:
        return {}, False

    results: Dict[str, Any] = {}
    chunk_size = max(1, min(int(ads_batch_size), 500))
    had_error = False
    for i in range(0, len(all_vars), chunk_size):
        if (time.monotonic() - ctrl_start) >= poll_timeout_seconds:
            had_error = True
            logger.warning(
                "Controller poll timeout (%.1fs) reached after %d/%d batch vars; keeping partial chunks",
                poll_timeout_seconds,
                len(results),
                len(all_vars),
                extra={"file_only": True},
            )
            break
        chunk = all_vars[i : i + chunk_size]
        try:
            chunk_res = plc_obj.read_list_by_name(chunk, ads_sub_commands=chunk_size)
            if not isinstance(chunk_res, dict):
                had_error = True
                break
            results.update(chunk_res)
        except Exception as exc:
            had_error = True
            logger.warning(
                "ADS batch chunk %d..%d failed (%s); keeping %d already-read vars",
                i,
                i + len(chunk),
                exc,
                len(results),
                extra={"file_only": True},
            )
            break

    return (results if results else None), had_error


def _poll_single_controller(
    controller: Dict[str, Any],
    port: int,
    poll_timeout_seconds: float,
    read_timeout_seconds: float,
    ads_batch_size: int,
    cycle_dt: str,
    throttler: Optional[ErrorThrottler],
) -> Dict[str, Any]:
    """Poll a single PLC controller and return its readings, mqtt items, status, and completeness."""
    net_id = controller["controller_net_id"]
    ctrl_name = controller.get("controller_name", net_id)
    ctrl_key = f"plc_ctrl_{net_id}"
    ctrl_start = time.monotonic()
    plc_obj = None

    outcome: Dict[str, Any] = {
        "net_id": net_id,
        "ctrl_name": ctrl_name,
        "status": STATUS_DISCONNECTED,
        "db_readings": [],
        "mqtt_items": [],
        "partial_meters": 0,
        "failed_meters": 0,
        "missing_params": 0,
        "missing_var_names": [],
    }

    try:
        plc_obj = pyads.Connection(net_id, port)
        if hasattr(plc_obj, "set_timeout"):
            plc_obj.set_timeout(int(read_timeout_seconds * 1000))
        plc_obj.open()
        # Confirm real ADS communication (open() alone does not verify route/reachability).
        plc_obj.read_by_name("GVL.controller_available", pyads.PLCTYPE_BOOL)
        if throttler:
            throttler.clear(logger, ctrl_key, f"PLC controller {ctrl_name} reconnected")
    except Exception as exc:
        msg = f"Failed to connect to PLC controller {ctrl_name} ({net_id}, port={port}): {exc}"
        if throttler:
            throttler.log_error(logger, ctrl_key, msg)
        else:
            logger.error(msg)
        if plc_obj is not None:
            try:
                plc_obj.close()
            except Exception:
                pass
        return outcome

    items = controller.get("items", [])
    ctrl_timed_out = False
    try:
        batch_results, batch_had_error = _read_controller_batch(
            plc_obj,
            items,
            ads_batch_size=ads_batch_size,
            ctrl_start=ctrl_start,
            poll_timeout_seconds=poll_timeout_seconds,
        )
        if batch_had_error and (time.monotonic() - ctrl_start) >= poll_timeout_seconds:
            ctrl_timed_out = True

        for item in items:
            meter_id = item["id"]
            meter_name = item["name"]
            mqtt_item_data: Dict[str, Any] = {
                "item_id": meter_id,
                "item_name": meter_name,
                "parameters": {},
            }
            row_data: Dict[str, Any] = {
                "meter_id": meter_id,
                "meter_name": meter_name,
                "dt": cycle_dt,
            }
            missing_fields: List[str] = []
            db_params_ok = 0
            all_params_ok = True

            for param in item.get("parameters", []):
                var_name = param["PLCVariableName"]
                full_name = f"GVL.{var_name}"
                col_name = param.get("columnName")
                try:
                    if batch_results is not None and full_name in batch_results:
                        val = batch_results[full_name]
                    else:
                        if (time.monotonic() - ctrl_start) >= poll_timeout_seconds:
                            ctrl_timed_out = True
                            raise TimeoutError(f"Controller poll timeout ({poll_timeout_seconds}s) exceeded")
                        val = plc_obj.read_by_name(full_name, param["PLCVariableDataType"])

                    if not _is_valid_numeric(val):
                        raise ValueError(f"Invalid/error value returned: {val!r}")

                    mqtt_item_data["parameters"][param["MQTTVariableName"]] = val
                    if param.get("dbWrite") and col_name:
                        row_data[col_name] = val
                        db_params_ok += 1
                except Exception as exc:
                    all_params_ok = False
                    outcome["missing_params"] += 1
                    outcome["missing_var_names"].append(f"{meter_id}.{var_name}")
                    if param.get("dbWrite") and col_name:
                        row_data[col_name] = None
                        missing_fields.append(col_name)
                    err_key = f"plc_var_{net_id}_{meter_id}_{var_name}"
                    msg = f"Error reading {ctrl_name}/{meter_id} {full_name}: {exc}"
                    if throttler:
                        throttler.log_error(logger, err_key, msg)
                    else:
                        logger.error(msg)

            outcome["mqtt_items"].append(mqtt_item_data)
            if db_params_ok > 0:
                if not all_params_ok:
                    row_data["is_partial"] = 1
                    row_data["missing_fields"] = missing_fields
                    outcome["partial_meters"] += 1
                else:
                    row_data["is_partial"] = 0
                    row_data["missing_fields"] = None
                outcome["db_readings"].append(row_data)
            elif item.get("parameters"):
                outcome["failed_meters"] += 1

        if not outcome["db_readings"] and (ctrl_timed_out or outcome["failed_meters"] > 0):
            outcome["status"] = STATUS_DISCONNECTED
            msg = (
                f"PLC controller {ctrl_name} ({net_id}) unreachable/all reads failed "
                f"(failed_meters={outcome['failed_meters']}, timeout={ctrl_timed_out})"
            )
            if throttler:
                throttler.log_error(logger, ctrl_key, msg)
            else:
                logger.error(msg)
        elif outcome["partial_meters"] > 0 or outcome["failed_meters"] > 0 or ctrl_timed_out:
            # Controller responded to ADS, but some meter/parameter data was incomplete/invalid (2.4b)
            outcome["status"] = STATUS_CONNECTED_INCOMPLETE
        else:
            outcome["status"] = STATUS_CONNECTED

        ctrl_elapsed_ms = (time.monotonic() - ctrl_start) * 1000.0
        logger.info(
            "PLC poll %s: status=%s items=%d db_rows=%d partial=%d failed=%d elapsed=%.1fms",
            ctrl_name,
            outcome["status"],
            len(items),
            len(outcome["db_readings"]),
            outcome["partial_meters"],
            outcome["failed_meters"],
            ctrl_elapsed_ms,
            extra={"file_only": True},
        )
        return outcome
    finally:
        try:
            plc_obj.close()
        except Exception:
            pass


def poll_controllers(
    controllers: List[Dict[str, Any]],
    port: int,
    poll_timeout_seconds: float,
    throttler: Optional[ErrorThrottler] = None,
    timezone_name: str = "Asia/Kolkata",
    read_timeout_seconds: float = 2.0,
    cycle_timeout_seconds: float = 30.0,
    ads_batch_size: int = 100,
    cycle_dt: Optional[str] = None,
    controller_statuses_out: Optional[Dict[str, Any]] = None,
    acquisition_report_out: Optional[Dict[str, Any]] = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], int]:
    """Read all meters from all controllers concurrently with bounded per-read/controller/cycle timeouts.

    One faulty/slow controller never blocks healthy controllers (1.4c), and stuck threads
    cannot pile up across cycles (1.4a).
    Returns (db_readings, mqtt_items, failed_controllers).
    """
    db_readings: List[Dict[str, Any]] = []
    mqtt_items: List[Dict[str, Any]] = []
    if cycle_dt is None:
        cycle_dt = datetime.now(ZoneInfo(timezone_name)).strftime("%Y-%m-%d %H:%M:%S")
    cycle_start = time.monotonic()

    results_by_net_id: Dict[str, Dict[str, Any]] = {}
    workers: List[Tuple[Dict[str, Any], threading.Thread]] = []

    def _run_guarded(ctrl: Dict[str, Any]) -> None:
        nid = ctrl["controller_net_id"]
        try:
            results_by_net_id[nid] = _poll_single_controller(
                controller=ctrl,
                port=port,
                poll_timeout_seconds=poll_timeout_seconds,
                read_timeout_seconds=read_timeout_seconds,
                ads_batch_size=ads_batch_size,
                cycle_dt=cycle_dt,
                throttler=throttler,
            )
        finally:
            with _IN_FLIGHT_LOCK:
                _IN_FLIGHT_CONTROLLERS.discard(nid)

    for controller in controllers:
        net_id = controller["controller_net_id"]
        ctrl_name = controller.get("controller_name", net_id)
        with _IN_FLIGHT_LOCK:
            if net_id in _IN_FLIGHT_CONTROLLERS:
                msg = f"Previous poll thread for {ctrl_name} is still hung; skipping spawn to prevent thread pile-up"
                if throttler:
                    throttler.log_error(logger, f"plc_stuck_{net_id}", msg)
                else:
                    logger.error(msg)
                results_by_net_id[net_id] = {
                    "net_id": net_id,
                    "ctrl_name": ctrl_name,
                    "status": STATUS_DISCONNECTED,
                    "db_readings": [],
                    "mqtt_items": [],
                    "partial_meters": 0,
                    "failed_meters": 0,
                    "missing_params": 0,
                }
                continue
            _IN_FLIGHT_CONTROLLERS.add(net_id)

        t = threading.Thread(
            target=_run_guarded,
            args=(controller,),
            name=f"plc-poll-{ctrl_name}",
            daemon=True,
        )
        workers.append((controller, t))
        t.start()

    cycle_deadline = cycle_start + float(cycle_timeout_seconds)
    for controller, t in workers:
        net_id = controller["controller_net_id"]
        ctrl_name = controller.get("controller_name", net_id)
        remaining = cycle_deadline - time.monotonic()
        if remaining > 0:
            t.join(timeout=min(remaining, float(poll_timeout_seconds) + 1.0))

        if t.is_alive() and net_id not in results_by_net_id:
            status = (
                STATUS_NOT_POLLED_TIMEOUT
                if (time.monotonic() - cycle_start) >= cycle_timeout_seconds
                else STATUS_DISCONNECTED
            )
            msg = f"PLC poll timeout exceeded for {ctrl_name} (status={status})"
            if throttler:
                throttler.log_error(logger, f"plc_ctrl_{net_id}_timeout", msg)
            else:
                logger.error(msg)
            results_by_net_id[net_id] = {
                "net_id": net_id,
                "ctrl_name": ctrl_name,
                "status": status,
                "db_readings": [],
                "mqtt_items": [],
                "partial_meters": 0,
                "failed_meters": 0,
                "missing_params": 0,
            }

    failed_controllers = 0
    partial_meters_total = 0
    failed_meters_total = 0
    missing_params_total = 0
    incomplete_controllers: List[str] = []

    for controller in controllers:
        net_id = controller["controller_net_id"]
        res = results_by_net_id.get(net_id, {})
        status = res.get("status", STATUS_NOT_POLLED_TIMEOUT)
        if controller_statuses_out is not None:
            controller_statuses_out[net_id] = status
        db_readings.extend(res.get("db_readings", []))
        mqtt_items.extend(res.get("mqtt_items", []))
        partial_meters_total += int(res.get("partial_meters", 0))
        failed_meters_total += int(res.get("failed_meters", 0))
        missing_params_total += int(res.get("missing_params", 0))
        if status in (STATUS_DISCONNECTED, STATUS_NOT_POLLED_TIMEOUT):
            failed_controllers += 1
            incomplete_controllers.append(res.get("ctrl_name", net_id))
        elif status == STATUS_CONNECTED_INCOMPLETE:
            incomplete_controllers.append(res.get("ctrl_name", net_id))

    is_incomplete = bool(
        failed_controllers > 0 or partial_meters_total > 0 or failed_meters_total > 0
    )
    if acquisition_report_out is not None:
        missing_vars_by_ctrl = {
            c["controller_net_id"]: {
                "ctrl_name": results_by_net_id.get(c["controller_net_id"], {}).get("ctrl_name", c.get("controller_name", c["controller_net_id"])),
                "status": results_by_net_id.get(c["controller_net_id"], {}).get("status", STATUS_NOT_POLLED_TIMEOUT),
                "missing_vars": list(results_by_net_id.get(c["controller_net_id"], {}).get("missing_var_names", [])),
            }
            for c in controllers
        }
        acquisition_report_out.update(
            {
                "is_incomplete": is_incomplete,
                "failed_controllers": failed_controllers,
                "partial_meters": partial_meters_total,
                "failed_meters": failed_meters_total,
                "missing_params": missing_params_total,
                "incomplete_controllers": incomplete_controllers,
                "missing_vars_by_ctrl": missing_vars_by_ctrl,
                "statuses": {c["controller_net_id"]: results_by_net_id.get(c["controller_net_id"], {}).get("status", STATUS_NOT_POLLED_TIMEOUT) for c in controllers},
            }
        )

    cycle_elapsed_ms = (time.monotonic() - cycle_start) * 1000.0
    if is_incomplete:
        logger.warning(
            "PLC cycle incomplete: readings=%d failed_controllers=%d partial_meters=%d failed_meters=%d elapsed=%.1fms",
            len(db_readings),
            failed_controllers,
            partial_meters_total,
            failed_meters_total,
            cycle_elapsed_ms,
            extra={"file_only": True},
        )
    else:
        logger.info(
            "PLC cycle complete: readings=%d failed_controllers=0 elapsed=%.1fms",
            len(db_readings),
            cycle_elapsed_ms,
            extra={"file_only": True},
        )
    return db_readings, mqtt_items, failed_controllers


def write_reset_meter_values(controllers: List[Dict[str, Any]], port: int, value: bool) -> None:
    """Write GVL.resetMeterValues only when explicitly enabled in config."""
    for controller in controllers:
        net_id = controller["controller_net_id"]
        ctrl_name = controller.get("controller_name", net_id)
        plc_obj = None
        try:
            plc_obj = pyads.Connection(net_id, port)
            plc_obj.open()
            plc_obj.write_by_name("GVL.resetMeterValues", value, pyads.PLCTYPE_BOOL)
        except Exception as exc:
            logger.error("Error writing GVL.resetMeterValues=%s to %s: %s", value, ctrl_name, exc)
        finally:
            if plc_obj is not None:
                try:
                    plc_obj.close()
                except Exception:
                    pass
