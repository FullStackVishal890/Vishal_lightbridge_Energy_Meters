"""PLC (Beckhoff TwinCAT ADS) read-only polling and legacy helpers."""

from datetime import datetime
import logging
import time
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import pyads

import gvl
from logger_setup import ErrorThrottler

logger = logging.getLogger(__name__)

plc_in = ""
plc_out = ""


def check_controller_availability(timeout_seconds: float = 10.0) -> bool:
    """Probe controllers once with a bounded timeout (non-blocking startup check)."""
    global plc_in, plc_out
    controllers = gvl.parameter_list[0]["controllers"]
    connected = 0
    unavailable = []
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
            logger.info("Controller %s (%s) available=%s", name, net_id, available, extra={"file_only": True})
            plc_in = conn
            plc_out = conn
            connected += 1
        except Exception as exc:
            logger.warning("Controller %s (%s) unavailable at startup: %s", name, net_id, exc, extra={"file_only": True})
            unavailable.append(name)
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
    return not unavailable


def poll_controllers(
    controllers: List[Dict[str, Any]],
    port: int,
    poll_timeout_seconds: float,
    throttler: Optional[ErrorThrottler] = None,
    timezone_name: str = "Asia/Kolkata",
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], int]:
    """Read all meters from all controllers with per-controller timeout and error isolation.

    Returns (db_readings, mqtt_items, failed_controller_count).
    """
    db_readings: List[Dict[str, Any]] = []
    mqtt_items: List[Dict[str, Any]] = []
    failed_controllers = 0
    cycle_dt = datetime.now(ZoneInfo(timezone_name)).strftime("%Y-%m-%d %H:%M:%S")

    for controller in controllers:
        net_id = controller["controller_net_id"]
        ctrl_name = controller.get("controller_name", net_id)
        ctrl_key = f"plc_ctrl_{net_id}"
        ctrl_start = time.monotonic()
        plc_obj = None

        try:
            plc_obj = pyads.Connection(net_id, port)
            if hasattr(plc_obj, "set_timeout"):
                plc_obj.set_timeout(int(poll_timeout_seconds * 1000))
            plc_obj.open()
            if throttler:
                throttler.clear(logger, ctrl_key, f"PLC controller {ctrl_name} ({net_id}) reconnected")
        except Exception as exc:
            failed_controllers += 1
            msg = f"Failed to connect to PLC controller {ctrl_name} ({net_id}:{port}): {exc}"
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

        try:
            for item in controller.get("items", []):
                if (time.monotonic() - ctrl_start) >= poll_timeout_seconds:
                    failed_controllers += 1
                    msg = f"Polling timeout ({poll_timeout_seconds}s) exceeded for controller {ctrl_name} ({net_id})"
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
                    try:
                        val = plc_obj.read_by_name(f"GVL.{var_name}", param["PLCVariableDataType"])
                        mqtt_item_data["parameters"][param["MQTTVariableName"]] = val
                        if param.get("dbWrite") and "columnName" in param:
                            row_data[param["columnName"]] = val
                    except Exception as exc:
                        meter_ok = False
                        err_key = f"plc_var_{net_id}_{meter_id}_{var_name}"
                        msg = f"Error reading {ctrl_name}/{meter_id} GVL.{var_name}: {exc}"
                        if throttler:
                            throttler.log_error(logger, err_key, msg)
                        else:
                            logger.error(msg)

                mqtt_items.append(mqtt_item_data)
                if meter_ok:
                    db_readings.append(row_data)
        finally:
            try:
                plc_obj.close()
            except Exception:
                pass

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
            logger.error("Error writing GVL.resetMeterValues=%s to %s (%s): %s", value, ctrl_name, net_id, exc)
        finally:
            if plc_obj is not None:
                try:
                    plc_obj.close()
                except Exception:
                    pass


# Legacy lighting functions retained in file per user preference (not called by app)
def setLightingAuto(x):
    try:
        plc_out.write_by_name("GVL.lightingOctopusAuto", x, pyads.PLCTYPE_BOOL)
    except Exception as exc:
        logger.error("setLightingAuto failed: %s", exc)


def startLightGroup(num):
    try:
        plc_out.write_by_name("GVL.light_group_" + str(num) + "_command", False, pyads.PLCTYPE_BOOL)
        logger.info("starting Light group %s", num)
    except Exception as exc:
        logger.error("startLightGroup failed: %s", exc)


def stopLightGroup(num):
    try:
        plc_out.write_by_name("GVL.light_group_" + str(num) + "_command", True, pyads.PLCTYPE_BOOL)
        logger.info("stopping Light Group %s", num)
    except Exception as exc:
        logger.error("stopLightGroup failed: %s", exc)
