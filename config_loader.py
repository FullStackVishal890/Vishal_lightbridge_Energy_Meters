"""Configuration loader and validator for lightbridge_Energy_Meters."""

import json
import os
import re
import sys
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError, available_timezones
from dotenv import dotenv_values

if getattr(sys, "frozen", False):
    PROJECT_DIR = os.path.dirname(os.path.abspath(sys.executable))
else:
    PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))

DEFAULT_ENV_PATH = os.path.join(PROJECT_DIR, ".env")
DEFAULT_CONFIG_PATH = os.path.join(PROJECT_DIR, "config.json")

_PLACEHOLDER_VALUES = {"", "CHANGE_ME", "YOUR_VALUE_HERE", "REPLACE_ME"}
_TABLE_NAME_RE = re.compile(r"^[A-Za-z0-9_]+$")


class ConfigError(ValueError):
    """Raised when configuration or environment variables are missing or invalid."""


def _is_missing_or_placeholder(val: Optional[str]) -> bool:
    if val is None:
        return True
    return str(val).strip() in _PLACEHOLDER_VALUES


def is_valid_ams_net_id(val: str) -> bool:
    """Return True if val is 6 dot-separated integers from 0 to 255."""
    parts = str(val).strip().split(".")
    if len(parts) != 6:
        return False
    for part in parts:
        if not part.isdigit():
            return False
        num = int(part)
        if num < 0 or num > 255:
            return False
    return True


def _parse_bool(val: Any, default: bool = False) -> bool:
    if isinstance(val, bool):
        return val
    if val is None:
        return default
    s = str(val).strip().lower()
    if s in ("true", "1", "yes", "on"):
        return True
    if s in ("false", "0", "no", "off"):
        return False
    raise ConfigError(f"Invalid boolean value: {val!r}")


def _resolve_path(path_value: str) -> str:
    if os.path.isabs(path_value):
        return path_value
    return os.path.join(PROJECT_DIR, path_value)


def load_and_validate_config(
    env_path: str = DEFAULT_ENV_PATH,
    config_path: str = DEFAULT_CONFIG_PATH,
) -> Dict[str, Any]:
    """Load .env and config.json from the app directory and validate all settings."""
    errors = []

    if not os.path.isfile(env_path):
        raise ConfigError(
            f"Missing .env file at {env_path}. Copy .env.example to .env and fill in credentials."
        )
    if not os.path.isfile(config_path):
        raise ConfigError(
            f"Missing config.json at {config_path}. Copy config.example.json to config.json."
        )

    # Load .env strictly from the app directory (never from parent folders)
    env_vals = dotenv_values(env_path)

    required_env = [
        "MYSQL_HOST",
        "MYSQL_PORT",
        "MYSQL_USER",
        "MYSQL_PASSWORD",
        "MYSQL_DATABASE",
        "MQTT_PORT",
    ]
    for key in required_env:
        if _is_missing_or_placeholder(env_vals.get(key)):
            errors.append(f".env: missing or placeholder value for {key}")

    for optional_secret in ("MQTT_USERNAME", "MQTT_PASSWORD"):
        raw_val = env_vals.get(optional_secret)
        if raw_val is not None and str(raw_val).strip() in (_PLACEHOLDER_VALUES - {""}):
            errors.append(f".env: placeholder value for {optional_secret}")

    raw_mqtt_broker = env_vals.get("MQTT_BROKER")
    mqtt_broker_key = "MQTT_BROKER"
    if _is_missing_or_placeholder(raw_mqtt_broker):
        raw_mqtt_broker = env_vals.get("MQTT_BROKER_URL")
        if not _is_missing_or_placeholder(raw_mqtt_broker):
            mqtt_broker_key = "MQTT_BROKER_URL"

    mqtt_host = ""
    if _is_missing_or_placeholder(raw_mqtt_broker):
        errors.append(".env: missing or placeholder value for MQTT_BROKER")
    else:
        mqtt_host = str(raw_mqtt_broker).strip()
        if "://" in mqtt_host or "/" in mqtt_host or ":" in mqtt_host or any(ch.isspace() for ch in mqtt_host):
            errors.append(
                f".env: {mqtt_broker_key} ({mqtt_host!r}) must be a hostname or IP only (no scheme, port, or path)"
            )

    raw_client_id = env_vals.get("MQTT_CLIENT_ID")
    if raw_client_id is not None and str(raw_client_id).strip() in (_PLACEHOLDER_VALUES - {""}):
        errors.append(".env: placeholder value for MQTT_CLIENT_ID (set a client ID or leave blank for auto)")
    mqtt_client_id = str(raw_client_id).strip() if raw_client_id is not None else ""

    mqtt_topic = str(env_vals.get("MQTT_TOPIC") or "lightbridgeElectricMeters").strip()
    mqtt_ask_topic = str(env_vals.get("MQTT_ASK_TOPIC") or "lightbridgeElectricMeters-ask").strip()
    if not mqtt_topic or mqtt_topic in _PLACEHOLDER_VALUES:
        errors.append(".env: invalid MQTT_TOPIC")
    if not mqtt_ask_topic or mqtt_ask_topic in _PLACEHOLDER_VALUES:
        errors.append(".env: invalid MQTT_ASK_TOPIC")

    mysql_port = 3306
    if not _is_missing_or_placeholder(env_vals.get("MYSQL_PORT")):
        try:
            mysql_port = int(str(env_vals["MYSQL_PORT"]).strip())
            if mysql_port <= 0 or mysql_port > 65535:
                errors.append(".env: MYSQL_PORT must be between 1 and 65535")
        except ValueError:
            errors.append(".env: MYSQL_PORT must be an integer")

    mqtt_port = 1883
    if not _is_missing_or_placeholder(env_vals.get("MQTT_PORT")):
        try:
            mqtt_port = int(str(env_vals["MQTT_PORT"]).strip())
            if mqtt_port <= 0 or mqtt_port > 65535:
                errors.append(".env: MQTT_PORT must be between 1 and 65535")
        except ValueError:
            errors.append(".env: MQTT_PORT must be an integer")

    mqtt_use_tls = _parse_bool(env_vals.get("MQTT_USE_TLS"), default=(mqtt_port == 8883))

    raw_ca_cert = env_vals.get("MQTT_CA_CERT")
    if _is_missing_or_placeholder(raw_ca_cert):
        raw_ca_cert = env_vals.get("MQTT_CA_CERTS")
    mqtt_ca_cert: Optional[str] = None
    if raw_ca_cert is not None and str(raw_ca_cert).strip() not in _PLACEHOLDER_VALUES:
        mqtt_ca_cert = _resolve_path(str(raw_ca_cert).strip())
        if not os.path.isfile(mqtt_ca_cert):
            errors.append(f".env: MQTT_CA_CERT file not found at {mqtt_ca_cert}")

    try:
        with open(config_path, "r", encoding="utf-8") as f:
            raw_cfg = json.load(f)
    except json.JSONDecodeError as exc:
        raise ConfigError(f"Invalid JSON in {config_path}: {exc}") from exc

    required_sections = ["mysql", "sqlite", "intervals", "plc", "logging"]
    for sec in required_sections:
        if sec not in raw_cfg or not isinstance(raw_cfg[sec], dict):
            errors.append(f"config.json: missing or invalid section '{sec}'")

    if errors:
        raise ConfigError("Configuration validation failed:\n  - " + "\n  - ".join(errors))

    # Validate mysql section
    mysql_cfg = raw_cfg["mysql"]
    table_name = mysql_cfg.get("table", "")
    if not isinstance(table_name, str) or not _TABLE_NAME_RE.match(table_name):
        errors.append("config.json: mysql.table must be a non-empty alphanumeric/underscore identifier")
    alerts_table = mysql_cfg.get("alerts_table", "lightbridge_alerts")
    if not isinstance(alerts_table, str) or not _TABLE_NAME_RE.match(alerts_table):
        errors.append("config.json: mysql.alerts_table must be a non-empty alphanumeric/underscore identifier")
    connect_timeout = mysql_cfg.get("connect_timeout_seconds", 10)
    if not isinstance(connect_timeout, (int, float)) or connect_timeout <= 0:
        errors.append("config.json: mysql.connect_timeout_seconds must be > 0")
    read_timeout = mysql_cfg.get("read_timeout_seconds", 15)
    if not isinstance(read_timeout, (int, float)) or read_timeout <= 0:
        errors.append("config.json: mysql.read_timeout_seconds must be > 0")
    write_timeout = mysql_cfg.get("write_timeout_seconds", 15)
    if not isinstance(write_timeout, (int, float)) or write_timeout <= 0:
        errors.append("config.json: mysql.write_timeout_seconds must be > 0")
    pool_size = mysql_cfg.get("pool_size", 3)
    if not isinstance(pool_size, int) or pool_size < 1 or pool_size > 10:
        errors.append("config.json: mysql.pool_size must be an integer between 1 and 10")

    # Validate sqlite section
    sqlite_path = raw_cfg["sqlite"].get("path", "")
    if not isinstance(sqlite_path, str) or not sqlite_path.strip():
        errors.append("config.json: sqlite.path must be a non-empty string")

    # Validate intervals section
    intervals = raw_cfg["intervals"]
    for key in (
        "collection_interval_seconds",
        "sync_interval_seconds",
        "sync_batch_size",
        "loop_sleep_seconds",
        "plc_poll_timeout_seconds",
        "mqtt_retry_seconds",
    ):
        val = intervals.get(key)
        if not isinstance(val, (int, float)) or val <= 0:
            errors.append(f"config.json: intervals.{key} must be a positive number")

    startup_sync_delay = intervals.get("startup_sync_delay_seconds", 5)
    if not isinstance(startup_sync_delay, (int, float)) or startup_sync_delay < 0:
        errors.append("config.json: intervals.startup_sync_delay_seconds must be >= 0")

    sync_batch_pause = intervals.get("sync_batch_pause_seconds", 0.5)
    if not isinstance(sync_batch_pause, (int, float)) or sync_batch_pause < 0:
        errors.append("config.json: intervals.sync_batch_pause_seconds must be >= 0")

    sync_max_batches = intervals.get("sync_max_batches_per_cycle", 50)
    if not isinstance(sync_max_batches, int) or sync_max_batches <= 0:
        errors.append("config.json: intervals.sync_max_batches_per_cycle must be a positive integer")

    plc_read_timeout = intervals.get("plc_read_timeout_seconds", 2.0)
    if not isinstance(plc_read_timeout, (int, float)) or plc_read_timeout <= 0:
        errors.append("config.json: intervals.plc_read_timeout_seconds must be > 0")

    plc_cycle_timeout = intervals.get("plc_cycle_timeout_seconds", 30.0)
    if not isinstance(plc_cycle_timeout, (int, float)) or plc_cycle_timeout <= 0:
        errors.append("config.json: intervals.plc_cycle_timeout_seconds must be > 0")

    plc_ads_batch_size = intervals.get("plc_ads_batch_size", 100)
    if not isinstance(plc_ads_batch_size, int) or plc_ads_batch_size <= 0 or plc_ads_batch_size > 500:
        errors.append("config.json: intervals.plc_ads_batch_size must be between 1 and 500")

    # Validate plc section
    plc_cfg = raw_cfg["plc"]
    if not isinstance(plc_cfg.get("controller_port"), int) or plc_cfg["controller_port"] <= 0:
        errors.append("config.json: plc.controller_port must be a positive integer")
    if not isinstance(plc_cfg.get("enable_reset_meter_values"), bool):
        errors.append("config.json: plc.enable_reset_meter_values must be a boolean")
    tz_name = plc_cfg.get("timezone", "Asia/Kolkata")
    if not isinstance(tz_name, str) or not tz_name.strip():
        errors.append(f"config.json: plc.timezone {tz_name!r} is not a valid IANA timezone")
    else:
        try:
            ZoneInfo(tz_name)
        except ZoneInfoNotFoundError:
            if not available_timezones():
                errors.append(
                    "config.json: plc.timezone cannot be validated because the IANA timezone database is unavailable; "
                    "run 'py -m pip install tzdata'"
                )
            else:
                errors.append(f"config.json: plc.timezone '{tz_name}' is not a valid IANA timezone")
        except ValueError:
            errors.append(f"config.json: plc.timezone '{tz_name}' is not a valid IANA timezone")

    controllers_net_ids: Dict[str, str] = {}
    ctrl_map = plc_cfg.get("controllers")
    if not isinstance(ctrl_map, dict) or not ctrl_map:
        errors.append("config.json: plc.controllers must be a non-empty mapping of controller names")
    else:
        for ctrl_name, ctrl_meta in ctrl_map.items():
            if not isinstance(ctrl_meta, dict) or not isinstance(ctrl_meta.get("net_id_env"), str) or not ctrl_meta["net_id_env"].strip():
                errors.append(f"config.json: plc.controllers['{ctrl_name}'].net_id_env must be a non-empty string")
                continue
            env_var = ctrl_meta["net_id_env"].strip()
            raw_net_id = env_vals.get(env_var)
            if _is_missing_or_placeholder(raw_net_id):
                errors.append(f".env: missing or placeholder value for {env_var} (controller {ctrl_name})")
            elif not is_valid_ams_net_id(str(raw_net_id)):
                errors.append(
                    f".env: {env_var} ({raw_net_id!r}) for controller {ctrl_name} must be a valid AMS Net ID "
                    "(six numbers 0-255 separated by dots, e.g. 192.168.20.55.1.1)"
                )
            else:
                controllers_net_ids[ctrl_name] = str(raw_net_id).strip()

    # Validate logging section
    log_cfg = raw_cfg["logging"]
    if not isinstance(log_cfg.get("file"), str) or not log_cfg["file"].strip():
        errors.append("config.json: logging.file must be a non-empty string")
    if log_cfg.get("level", "").upper() not in ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"):
        errors.append("config.json: logging.level must be DEBUG, INFO, WARNING, ERROR, or CRITICAL")
    if not isinstance(log_cfg.get("max_bytes"), int) or log_cfg["max_bytes"] <= 0:
        errors.append("config.json: logging.max_bytes must be a positive integer")
    if not isinstance(log_cfg.get("backup_count"), int) or log_cfg["backup_count"] < 1:
        errors.append("config.json: logging.backup_count must be >= 1")
    if not isinstance(log_cfg.get("error_cooldown_seconds"), (int, float)) or log_cfg["error_cooldown_seconds"] < 0:
        errors.append("config.json: logging.error_cooldown_seconds must be >= 0")

    if errors:
        raise ConfigError("Configuration validation failed:\n  - " + "\n  - ".join(errors))

    return {
        "mysql": {
            "host": str(env_vals["MYSQL_HOST"]).strip(),
            "port": mysql_port,
            "user": str(env_vals["MYSQL_USER"]).strip(),
            "password": str(env_vals["MYSQL_PASSWORD"]).strip(),
            "database": str(env_vals["MYSQL_DATABASE"]).strip(),
            "table": table_name.strip(),
            "alerts_table": alerts_table.strip(),
            "connect_timeout_seconds": int(connect_timeout),
            "read_timeout_seconds": int(read_timeout),
            "write_timeout_seconds": int(write_timeout),
            "pool_size": int(pool_size),
        },
        "mqtt": {
            "host": mqtt_host,
            "server_url": mqtt_host,
            "port": mqtt_port,
            "user": str(env_vals.get("MQTT_USERNAME") or "").strip(),
            "pass": str(env_vals.get("MQTT_PASSWORD") or "").strip(),
            "use_tls": mqtt_use_tls,
            "ca_cert": mqtt_ca_cert,
            "topic": mqtt_topic,
            "ask_topic": mqtt_ask_topic,
            "client_id": mqtt_client_id,
        },
        "sqlite": {
            "path": _resolve_path(sqlite_path.strip()),
        },
        "intervals": {
            "collection_interval_seconds": float(intervals["collection_interval_seconds"]),
            "sync_interval_seconds": float(intervals["sync_interval_seconds"]),
            "startup_sync_delay_seconds": float(startup_sync_delay),
            "sync_batch_size": int(intervals["sync_batch_size"]),
            "sync_batch_pause_seconds": float(sync_batch_pause),
            "sync_max_batches_per_cycle": int(sync_max_batches),
            "loop_sleep_seconds": float(intervals["loop_sleep_seconds"]),
            "plc_read_timeout_seconds": float(plc_read_timeout),
            "plc_poll_timeout_seconds": float(intervals["plc_poll_timeout_seconds"]),
            "plc_cycle_timeout_seconds": float(plc_cycle_timeout),
            "plc_ads_batch_size": int(plc_ads_batch_size),
            "mqtt_retry_seconds": float(intervals["mqtt_retry_seconds"]),
        },
        "plc": {
            "controller_port": int(plc_cfg["controller_port"]),
            "enable_reset_meter_values": bool(plc_cfg["enable_reset_meter_values"]),
            "timezone": tz_name,
            "controllers": controllers_net_ids,
        },
        "logging": {
            "file": _resolve_path(log_cfg["file"].strip()),
            "level": log_cfg["level"].upper(),
            "max_bytes": int(log_cfg["max_bytes"]),
            "backup_count": int(log_cfg["backup_count"]),
            "error_cooldown_seconds": float(log_cfg["error_cooldown_seconds"]),
        },
    }
