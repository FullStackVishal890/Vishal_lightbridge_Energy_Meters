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


def _validate_broker_host(raw_val: Optional[str], key_name: str, errors: list) -> str:
    if _is_missing_or_placeholder(raw_val):
        errors.append(f".env: missing or placeholder value for {key_name}")
        return ""
    host = str(raw_val).strip()
    if "://" in host or "/" in host or ":" in host or any(ch.isspace() for ch in host):
        errors.append(
            f".env: {key_name} must be a hostname or IP only (no scheme, port, or path)"
        )
        return ""
    return host


def _validate_port(raw_val: Optional[str], key_name: str, default: int, errors: list) -> int:
    if _is_missing_or_placeholder(raw_val):
        return default
    try:
        port = int(str(raw_val).strip())
        if port <= 0 or port > 65535:
            errors.append(f".env: {key_name} must be between 1 and 65535")
            return default
        return port
    except ValueError:
        errors.append(f".env: {key_name} must be an integer")
        return default


def _build_test_topic(raw_val: Optional[str], default_name: str, prefix: str, key_name: str, errors: list) -> str:
    if raw_val is not None and str(raw_val).strip() in (_PLACEHOLDER_VALUES - {""}):
        errors.append(f".env: placeholder value for {key_name}")
        return ""
    base = str(raw_val).strip() if raw_val is not None and str(raw_val).strip() else default_name
    topic = base if base.startswith(prefix) else f"{prefix}{base.lstrip('/')}"
    if not topic.startswith("test/") or len(topic) <= len("test/"):
        errors.append(f".env: resolved {key_name} ({topic!r}) must start with 'test/'")
    return topic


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

    raw_mode = env_vals.get("MQTT_MODE")
    if raw_mode is None or not str(raw_mode).strip():
        mqtt_mode = "main"
    else:
        mqtt_mode = str(raw_mode).strip().lower()
        if mqtt_mode not in ("main", "test"):
            raise ConfigError(
                f".env: invalid MQTT_MODE={raw_mode!r}. Allowed values are 'main' or 'test'."
            )

    required_env = [
        "MYSQL_HOST",
        "MYSQL_PORT",
        "MYSQL_USER",
        "MYSQL_PASSWORD",
        "MYSQL_DATABASE",
    ]
    if mqtt_mode == "main":
        required_env.append("MQTT_PORT")
    for key in required_env:
        if _is_missing_or_placeholder(env_vals.get(key)):
            errors.append(f".env: missing or placeholder value for {key}")

    mysql_port = _validate_port(env_vals.get("MYSQL_PORT"), "MYSQL_PORT", 3306, errors)

    main_client_id = str(env_vals.get("MQTT_CLIENT_ID") or "").strip()
    if mqtt_mode == "main":
        for optional_secret in ("MQTT_USERNAME", "MQTT_PASSWORD"):
            raw_val = env_vals.get(optional_secret)
            if raw_val is not None and str(raw_val).strip() in (_PLACEHOLDER_VALUES - {""}):
                errors.append(f".env: placeholder value for {optional_secret}")

        mqtt_host = _validate_broker_host(env_vals.get("MQTT_BROKER"), "MQTT_BROKER", errors)
        raw_client_id = env_vals.get("MQTT_CLIENT_ID")
        if raw_client_id is not None and str(raw_client_id).strip() in (_PLACEHOLDER_VALUES - {""}):
            errors.append(".env: placeholder value for MQTT_CLIENT_ID (set a client ID or leave blank for auto)")
        mqtt_client_id = main_client_id

        mqtt_topic = str(env_vals.get("MQTT_TOPIC") or "lightbridgeElectricMeters").strip()
        mqtt_ask_topic = str(env_vals.get("MQTT_ASK_TOPIC") or "lightbridgeElectricMeters-ask").strip()
        if not mqtt_topic or mqtt_topic in _PLACEHOLDER_VALUES:
            errors.append(".env: invalid MQTT_TOPIC")
        if not mqtt_ask_topic or mqtt_ask_topic in _PLACEHOLDER_VALUES:
            errors.append(".env: invalid MQTT_ASK_TOPIC")

        mqtt_port = _validate_port(env_vals.get("MQTT_PORT"), "MQTT_PORT", 1883, errors)
        mqtt_use_tls = _parse_bool(env_vals.get("MQTT_USE_TLS"), default=(mqtt_port == 8883))

        raw_ca_cert = env_vals.get("MQTT_CA_CERT")
        mqtt_ca_cert: Optional[str] = None
        if raw_ca_cert is not None and str(raw_ca_cert).strip() not in _PLACEHOLDER_VALUES:
            mqtt_ca_cert = _resolve_path(str(raw_ca_cert).strip())
            if not os.path.isfile(mqtt_ca_cert):
                errors.append(f".env: MQTT_CA_CERT file not found at {mqtt_ca_cert}")

        mqtt_user = str(env_vals.get("MQTT_USERNAME") or "").strip()
        mqtt_pass = str(env_vals.get("MQTT_PASSWORD") or "").strip()
    else:
        for test_required in (
            "TEST_MQTT_BROKER",
            "TEST_MQTT_PORT",
            "TEST_MQTT_USE_TLS",
            "TEST_MQTT_CLIENT_ID",
            "TEST_MQTT_TOPIC_PREFIX",
        ):
            if _is_missing_or_placeholder(env_vals.get(test_required)):
                errors.append(f".env: missing or placeholder value for {test_required} (required in test mode)")

        for optional_secret in ("TEST_MQTT_USERNAME", "TEST_MQTT_PASSWORD"):
            raw_val = env_vals.get(optional_secret)
            if raw_val is not None and str(raw_val).strip() in (_PLACEHOLDER_VALUES - {""}):
                errors.append(f".env: placeholder value for {optional_secret}")

        mqtt_host = _validate_broker_host(env_vals.get("TEST_MQTT_BROKER"), "TEST_MQTT_BROKER", errors) if not _is_missing_or_placeholder(env_vals.get("TEST_MQTT_BROKER")) else ""
        mqtt_port = _validate_port(env_vals.get("TEST_MQTT_PORT"), "TEST_MQTT_PORT", 1883, errors)

        mqtt_use_tls = False
        if not _is_missing_or_placeholder(env_vals.get("TEST_MQTT_USE_TLS")):
            try:
                mqtt_use_tls = _parse_bool(env_vals.get("TEST_MQTT_USE_TLS"))
            except ConfigError as exc:
                errors.append(f".env: TEST_MQTT_USE_TLS {exc}")

        mqtt_client_id = str(env_vals.get("TEST_MQTT_CLIENT_ID") or "").strip()
        if mqtt_client_id and main_client_id and mqtt_client_id == main_client_id:
            errors.append(".env: TEST_MQTT_CLIENT_ID must differ from MQTT_CLIENT_ID")

        raw_prefix = str(env_vals.get("TEST_MQTT_TOPIC_PREFIX") or "").strip()
        if raw_prefix and not raw_prefix.startswith("test/"):
            errors.append(".env: TEST_MQTT_TOPIC_PREFIX must start with 'test/'")
        topic_prefix = raw_prefix if raw_prefix.endswith("/") else f"{raw_prefix}/"

        mqtt_topic = _build_test_topic(
            env_vals.get("TEST_MQTT_TOPIC"), "lightbridgeElectricMeters", topic_prefix, "TEST_MQTT_TOPIC", errors
        )
        mqtt_ask_topic = _build_test_topic(
            env_vals.get("TEST_MQTT_ASK_TOPIC"), "lightbridgeElectricMeters-ask", topic_prefix, "TEST_MQTT_ASK_TOPIC", errors
        )

        raw_ca_cert = env_vals.get("TEST_MQTT_CA_CERT")
        mqtt_ca_cert = None
        if raw_ca_cert is not None and str(raw_ca_cert).strip() not in _PLACEHOLDER_VALUES:
            mqtt_ca_cert = _resolve_path(str(raw_ca_cert).strip())
            if not os.path.isfile(mqtt_ca_cert):
                errors.append(f".env: TEST_MQTT_CA_CERT file not found at {mqtt_ca_cert}")

        mqtt_user = str(env_vals.get("TEST_MQTT_USERNAME") or "").strip()
        mqtt_pass = str(env_vals.get("TEST_MQTT_PASSWORD") or "").strip()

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
    plc_events_table = mysql_cfg.get("plc_events_table", "lightbridge_plc_connection_events")
    if not isinstance(plc_events_table, str) or not _TABLE_NAME_RE.match(plc_events_table):
        errors.append("config.json: mysql.plc_events_table must be a non-empty alphanumeric/underscore identifier")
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

    test_table = ""
    test_alerts_table = ""
    test_plc_events_table = ""
    test_sqlite_path = ""
    if mqtt_mode == "test":
        test_table = mysql_cfg.get("test_table", "")
        if not isinstance(test_table, str) or not _TABLE_NAME_RE.match(test_table):
            errors.append("config.json: mysql.test_table must be a non-empty alphanumeric/underscore identifier in test mode")
        elif test_table == table_name:
            errors.append("config.json: mysql.test_table must differ from mysql.table")

        test_alerts_table = mysql_cfg.get("test_alerts_table", "")
        if not isinstance(test_alerts_table, str) or not _TABLE_NAME_RE.match(test_alerts_table):
            errors.append("config.json: mysql.test_alerts_table must be a non-empty alphanumeric/underscore identifier in test mode")
        elif test_alerts_table == alerts_table:
            errors.append("config.json: mysql.test_alerts_table must differ from mysql.alerts_table")

        test_plc_events_table = mysql_cfg.get("test_plc_events_table", f"test_{plc_events_table}")
        if not isinstance(test_plc_events_table, str) or not _TABLE_NAME_RE.match(test_plc_events_table):
            errors.append("config.json: mysql.test_plc_events_table must be a non-empty alphanumeric/underscore identifier in test mode")
        elif test_plc_events_table == plc_events_table:
            errors.append("config.json: mysql.test_plc_events_table must differ from mysql.plc_events_table")

        test_sqlite_path = raw_cfg["sqlite"].get("test_path", "")
        if not isinstance(test_sqlite_path, str) or not test_sqlite_path.strip():
            errors.append("config.json: sqlite.test_path must be a non-empty string in test mode")
        elif _resolve_path(test_sqlite_path.strip()) == _resolve_path(sqlite_path.strip()):
            errors.append("config.json: sqlite.test_path must differ from sqlite.path")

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

    plc_health_check_interval = intervals.get("plc_health_check_interval_seconds", 30)
    if not isinstance(plc_health_check_interval, (int, float)) or isinstance(plc_health_check_interval, bool) or plc_health_check_interval <= 0:
        errors.append("config.json: intervals.plc_health_check_interval_seconds must be > 0")

    # Validate plc section
    plc_cfg = raw_cfg["plc"]
    if not isinstance(plc_cfg.get("controller_port"), int) or plc_cfg["controller_port"] <= 0:
        errors.append("config.json: plc.controller_port must be a positive integer")
    if not isinstance(plc_cfg.get("enable_reset_meter_values"), bool):
        errors.append("config.json: plc.enable_reset_meter_values must be a boolean")
    disconnect_failure_threshold = plc_cfg.get("disconnect_failure_threshold", 1)
    if not isinstance(disconnect_failure_threshold, int) or isinstance(disconnect_failure_threshold, bool) or disconnect_failure_threshold < 1:
        errors.append("config.json: plc.disconnect_failure_threshold must be a positive integer")
    disconnect_confirm_seconds = plc_cfg.get("disconnect_confirm_seconds", 0)
    if not isinstance(disconnect_confirm_seconds, (int, float)) or isinstance(disconnect_confirm_seconds, bool) or disconnect_confirm_seconds < 0:
        errors.append("config.json: plc.disconnect_confirm_seconds must be >= 0")

    site_name = (
        str(env_vals.get("SITE_NAME") or "").strip()
        or str(plc_cfg.get("site_name") or "").strip()
        or "Lightbridge"
    )
    if site_name in _PLACEHOLDER_VALUES:
        site_name = "Lightbridge"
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
                    f".env: {env_var} for controller {ctrl_name} must be a valid AMS Net ID "
                    "(six numbers 0-255 separated by dots, e.g. 192.0.2.10.1.1)"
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

    # Load email section (missing credentials/URL/recipients must NOT crash the app)
    raw_email = raw_cfg.get("email")
    if raw_email is None:
        email_cfg: Dict[str, Any] = {}
    elif not isinstance(raw_email, dict):
        errors.append("config.json: email must be an object when provided")
        email_cfg = {}
    else:
        email_cfg = raw_email

    def _clean_email_str(val: Any) -> str:
        if val is None:
            return ""
        s = str(val).strip()
        return "" if s in _PLACEHOLDER_VALUES else s

    email_url = _clean_email_str(env_vals.get("EMAIL_URL")) or _clean_email_str(email_cfg.get("url"))
    email_username = _clean_email_str(env_vals.get("EMAIL_USERNAME")) or _clean_email_str(email_cfg.get("username"))
    email_password = _clean_email_str(env_vals.get("EMAIL_PASSWORD")) or _clean_email_str(email_cfg.get("password"))

    raw_recipients = email_cfg.get("recipients", [])
    email_recipients: list = []
    if isinstance(raw_recipients, str):
        email_recipients = [r.strip() for r in raw_recipients.split(",") if r.strip()]
    elif isinstance(raw_recipients, list):
        email_recipients = [str(r).strip() for r in raw_recipients if str(r).strip()]
    elif raw_recipients is not None:
        errors.append("config.json: email.recipients must be a list or comma-separated string")

    raw_test_recipients = email_cfg.get("test_recipients", [])
    email_test_recipients: list = []
    if isinstance(raw_test_recipients, str):
        email_test_recipients = [r.strip() for r in raw_test_recipients.split(",") if r.strip()]
    elif isinstance(raw_test_recipients, list):
        email_test_recipients = [str(r).strip() for r in raw_test_recipients if str(r).strip()]
    elif raw_test_recipients is not None:
        errors.append("config.json: email.test_recipients must be a list or comma-separated string")

    email_timeout = email_cfg.get("timeout_seconds", 15)
    if not isinstance(email_timeout, (int, float)) or isinstance(email_timeout, bool) or email_timeout <= 0:
        errors.append("config.json: email.timeout_seconds must be > 0")

    email_max_retries = email_cfg.get("max_retries", 3)
    if not isinstance(email_max_retries, int) or isinstance(email_max_retries, bool) or email_max_retries < 1:
        errors.append("config.json: email.max_retries must be a positive integer")

    email_retry_delay = email_cfg.get("retry_delay_seconds", 2)
    if not isinstance(email_retry_delay, (int, float)) or isinstance(email_retry_delay, bool) or email_retry_delay < 0:
        errors.append("config.json: email.retry_delay_seconds must be >= 0")

    email_retry_interval = email_cfg.get("retry_interval_seconds", 60)
    if not isinstance(email_retry_interval, (int, float)) or isinstance(email_retry_interval, bool) or email_retry_interval <= 0:
        errors.append("config.json: email.retry_interval_seconds must be > 0")

    if errors:
        raise ConfigError("Configuration validation failed:\n  - " + "\n  - ".join(errors))

    active_table = test_table.strip() if mqtt_mode == "test" else table_name.strip()
    active_alerts_table = test_alerts_table.strip() if mqtt_mode == "test" else alerts_table.strip()
    active_plc_events_table = test_plc_events_table.strip() if mqtt_mode == "test" else plc_events_table.strip()
    active_sqlite_path = _resolve_path(test_sqlite_path.strip() if mqtt_mode == "test" else sqlite_path.strip())

    return {
        "mode": mqtt_mode,
        "mysql": {
            "host": str(env_vals["MYSQL_HOST"]).strip(),
            "port": mysql_port,
            "user": str(env_vals["MYSQL_USER"]).strip(),
            "password": str(env_vals["MYSQL_PASSWORD"]).strip(),
            "database": str(env_vals["MYSQL_DATABASE"]).strip(),
            "table": active_table,
            "alerts_table": active_alerts_table,
            "plc_events_table": active_plc_events_table,
            "connect_timeout_seconds": int(connect_timeout),
            "read_timeout_seconds": int(read_timeout),
            "write_timeout_seconds": int(write_timeout),
            "pool_size": int(pool_size),
        },
        "mqtt": {
            "mode": mqtt_mode,
            "host": mqtt_host,
            "port": mqtt_port,
            "user": mqtt_user,
            "pass": mqtt_pass,
            "use_tls": mqtt_use_tls,
            "ca_cert": mqtt_ca_cert,
            "topic": mqtt_topic,
            "ask_topic": mqtt_ask_topic,
            "client_id": mqtt_client_id,
        },
        "sqlite": {
            "path": active_sqlite_path,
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
            "plc_health_check_interval_seconds": float(plc_health_check_interval),
            "mqtt_retry_seconds": float(intervals["mqtt_retry_seconds"]),
        },
        "plc": {
            "site_name": site_name,
            "controller_port": int(plc_cfg["controller_port"]),
            "enable_reset_meter_values": bool(plc_cfg["enable_reset_meter_values"]),
            "timezone": tz_name,
            "disconnect_failure_threshold": int(disconnect_failure_threshold),
            "disconnect_confirm_seconds": float(disconnect_confirm_seconds),
            "controllers": controllers_net_ids,
        },
        "logging": {
            "file": _resolve_path(log_cfg["file"].strip()),
            "level": log_cfg["level"].upper(),
            "max_bytes": int(log_cfg["max_bytes"]),
            "backup_count": int(log_cfg["backup_count"]),
            "error_cooldown_seconds": float(log_cfg["error_cooldown_seconds"]),
        },
        "email": {
            "url": email_url,
            "username": email_username,
            "password": email_password,
            "recipients": email_recipients,
            "test_recipients": email_test_recipients,
            "timeout_seconds": float(email_timeout),
            "max_retries": int(email_max_retries),
            "retry_delay_seconds": float(email_retry_delay),
            "retry_interval_seconds": float(email_retry_interval),
        },
    }
