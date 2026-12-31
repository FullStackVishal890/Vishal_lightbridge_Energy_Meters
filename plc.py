"""PLC (Beckhoff TwinCAT ADS) read-only polling with ADS batch reads and bounded timeouts."""

from datetime import datetime
import logging
import math
import time
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import pyads

import gvl
from logger_setup import ErrorThrottler

logger = logging.getLogger(__name__)


def _is_valid_numeric(val: Any) -> bool:
    """Return True only if val is a finite int/float (rejects bool, None, and ADS error strings)."""
    if val is None or isinstance(val, bool):
        return False
    if not isinstance(val, (int, float)):
        return False
    return math.isfinite(float(val))


def check_controllers_status(timeout_seconds: float = 2.0) -> Dict[str, bool]:
    """Probe controllers once with a bounded timeout and return {net_id: connected}."""
    controllers = gvl.parameter_list[0]["controllers"]
    connected = 0
    unavailable = []
    statuses: Dict[str, bool] = {}
    for controller in controllers:
        net_id = controller["controller_net_id"]
        name = controller.get("controller_name", net_id)
        conn = None
        try:
            conn = pyads.Connection(net_id, gvl.controller_port)
            if hasattr(conn, "set_timeout"):
                conn.set_timeout(int(timeout_seconds * 1000))
            conn.open()
            available = conn.read_by_name("GVL.controller_available", pyads.PLCTYPE_BOOL)
            logger.info("Controller %s available=%s", name, available, extra={"file_only": True})
            connected += 1
            statuses[net_id] = True
        except Exception as exc:
            logger.warning("Controller %s unavailable at startup: %s", name, exc, extra={"file_only": True})
            unavailable.append(name)
            statuses[net_id] = False
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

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


def check_controller_availability(timeout_seconds: float = 2.0) -> bool:
    """Probe controllers once with a bounded timeout (non-blocking startup check)."""
    statuses = check_controllers_status(timeout_seconds=timeout_seconds)
    return all(statuses.values())


def _read_controller_batch(
    plc_obj: Any,
    items: List[Dict[str, Any]],
    ads_batch_size: int,
    ctrl_start: float,
    poll_timeout_seconds: float,
) -> Optional[Dict[str, Any]]:
    """Attempt ADS sum-read via read_list_by_name in bounded chunks.

    Returns dict of full_var_name -> value/error_str, or None if batch read is unsupported/failed.
    """
    if not hasattr(plc_obj, "read_list_by_name"):
        return None

    all_vars: List[str] = []
    for item in items:
        for param in item.get("parameters", []):
            all_vars.append(f"GVL.{param['PLCVariableName']}")

    if not all_vars:
        return {}

    results: Dict[str, Any] = {}
    chunk_size = max(1, min(int(ads_batch_size), 500))
    for i in range(0, len(all_vars), chunk_size):
        if (time.monotonic() - ctrl_start) >= poll_timeout_seconds:
            raise TimeoutError(f"Controller poll timeout ({poll_timeout_seconds}s) exceeded during batch read")
        chunk = all_vars[i : i + chunk_size]
        chunk_res = plc_obj.read_list_by_name(chunk, ads_sub_commands=chunk_size)
        if not isinstance(chunk_res, dict):
            return None
        results.update(chunk_res)
    return results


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
    controller_statuses_out: Optional[Dict[str, bool]] = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], int]:
    """Read all meters from all controllers using ADS batch reads with per-read/controller/cycle timeouts.

    Returns (db_readings, mqtt_items, failed_controller_count).
    """
    db_readings: List[Dict[str, Any]] = []
    mqtt_items: List[Dict[str, Any]] = []
    failed_controllers = 0
    if cycle_dt is None:
        cycle_dt = datetime.now(ZoneInfo(timezone_name)).strftime("%Y-%m-%d %H:%M:%S")
    cycle_start = time.monotonic()

    for idx, controller in enumerate(controllers):
        if (time.monotonic() - cycle_start) >= cycle_timeout_seconds:
            failed_controllers += 1
            if controller_statuses_out is not None:
                for rem_ctrl in controllers[idx:]:
                    controller_statuses_out[rem_ctrl["controller_net_id"]] = False
            msg = f"PLC cycle timeout ({cycle_timeout_seconds}s) exceeded before polling {controller.get('controller_name', '')}"
            if throttler:
                throttler.log_error(logger, "plc_cycle_timeout", msg)
            else:
                logger.error(msg)
            break

        net_id = controller["controller_net_id"]
        ctrl_name = controller.get("controller_name", net_id)
        ctrl_key = f"plc_ctrl_{net_id}"
        ctrl_start = time.monotonic()
        plc_obj = None

        try:
            plc_obj = pyads.Connection(net_id, port)
            if hasattr(plc_obj, "set_timeout"):
                plc_obj.set_timeout(int(read_timeout_seconds * 1000))
            plc_obj.open()
            if throttler:
                throttler.clear(logger, ctrl_key, f"PLC controller {ctrl_name} reconnected")
        except Exception as exc:
            failed_controllers += 1
            if controller_statuses_out is not None:
                controller_statuses_out[net_id] = False
            msg = f"Failed to connect to PLC controller {ctrl_name} (port={port}): {exc}"
            if throttler:
                throttler.log_error(logger, ctrl_key, msg)
            else:
                logger.error(msg)
            if plc_obj is not None:
                try:
                    plc_obj.close()
                except Exception:
                    pass
            continue

        items = controller.get("items", [])
        ctrl_timed_out = False
        any_meter_ok = False
        try:
            batch_results: Optional[Dict[str, Any]] = None
            try:
                batch_results = _read_controller_batch(
                    plc_obj,
                    items,
                    ads_batch_size=ads_batch_size,
                    ctrl_start=ctrl_start,
                    poll_timeout_seconds=poll_timeout_seconds,
                )
            except TimeoutError as exc:
                failed_controllers += 1
                ctrl_timed_out = True
                if controller_statuses_out is not None:
                    controller_statuses_out[net_id] = False
                msg = f"Polling timeout ({poll_timeout_seconds}s) exceeded for controller {ctrl_name}: {exc}"
                if throttler:
                    throttler.log_error(logger, f"{ctrl_key}_timeout", msg)
                else:
                    logger.error(msg)
                continue
            except Exception as exc:
                logger.warning(
                    "ADS batch read failed on %s, falling back to per-variable reads: %s",
                    ctrl_name,
                    exc,
                    extra={"file_only": True},
                )
                batch_results = None

            for item in items:
                if (time.monotonic() - ctrl_start) >= poll_timeout_seconds or (
                    time.monotonic() - cycle_start
                ) >= cycle_timeout_seconds:
                    failed_controllers += 1
                    ctrl_timed_out = True
                    msg = f"Polling timeout exceeded for controller {ctrl_name}"
                    if throttler:
                        throttler.log_error(logger, f"{ctrl_key}_timeout", msg)
                    else:
                        logger.error(msg)
                    break

                meter_id = item["id"]
                meter_name = item["name"]
                mqtt_item_data = {
                    "item_id": meter_id,
                    "item_name": meter_name,
                    "parameters": {},
                }
                row_data: Dict[str, Any] = {
                    "meter_id": meter_id,
                    "meter_name": meter_name,
                    "dt": cycle_dt,
                }
                meter_ok = True

                for param in item.get("parameters", []):
                    var_name = param["PLCVariableName"]
                    full_name = f"GVL.{var_name}"
                    try:
                        if batch_results is not None:
                            if full_name not in batch_results:
                                raise ValueError(f"Missing {full_name} in ADS batch response")
                            val = batch_results[full_name]
                        else:
                            val = plc_obj.read_by_name(full_name, param["PLCVariableDataType"])

                        if not _is_valid_numeric(val):
                            raise ValueError(f"Invalid/error value returned: {val!r}")

                        mqtt_item_data["parameters"][param["MQTTVariableName"]] = val
                        if param.get("dbWrite") and "columnName" in param:
                            row_data[param["columnName"]] = val
                    except Exception as exc:
                        meter_ok = False
                        err_key = f"plc_var_{net_id}_{meter_id}_{var_name}"
                        msg = f"Error reading {ctrl_name}/{meter_id} {full_name}: {exc}"
                        if throttler:
                            throttler.log_error(logger, err_key, msg)
                        else:
                            logger.error(msg)

                mqtt_items.append(mqtt_item_data)
                if meter_ok:
                    any_meter_ok = True
                    db_readings.append(row_data)

            if controller_statuses_out is not None:
                controller_statuses_out[net_id] = (not ctrl_timed_out) and (not items or any_meter_ok)

            ctrl_elapsed_ms = (time.monotonic() - ctrl_start) * 1000.0
            logger.info(
                "PLC poll %s: items=%d mode=%s elapsed=%.1fms",
                ctrl_name,
                len(items),
                "batch" if batch_results is not None else "single",
                ctrl_elapsed_ms,
                extra={"file_only": True},
            )
        finally:
            try:
                plc_obj.close()
            except Exception:
                pass

    cycle_elapsed_ms = (time.monotonic() - cycle_start) * 1000.0
    logger.info(
        "PLC cycle complete: readings=%d failed_controllers=%d elapsed=%.1fms",
        len(db_readings),
        failed_controllers,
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
