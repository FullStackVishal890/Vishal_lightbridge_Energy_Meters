"""MQTT client wrapper with TLS support, non-blocking connect, and clean shutdown."""

import logging
import os
import ssl
import time
from typing import Any, Dict, Optional
from urllib.parse import urlparse

import paho.mqtt.client as mqtt

import gvl
import plc  # noqa: F401 (kept for compatibility)
from logger_setup import ErrorThrottler

logger = logging.getLogger(__name__)

_ASK_TOPIC = "lightbridgeElectricMeters-ask"
_MAX_RETRY_SECONDS = 300.0
_connected = False
_loop_started = False
_tls_configured = False
_last_attempt = 0.0
_consecutive_failures = 0


def _create_client() -> mqtt.Client:
    client_id = f"lightbridge_em_{os.getpid()}_{int(time.time())}"
    if hasattr(mqtt, "CallbackAPIVersion"):
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION1, client_id=client_id)
    else:
        client = mqtt.Client(client_id=client_id)
    if hasattr(client, "reconnect_delay_set"):
        client.reconnect_delay_set(min_delay=1, max_delay=int(_MAX_RETRY_SECONDS))
    return client


def handle_message(topic: str, payload: str) -> None:
    if topic == _ASK_TOPIC:
        logger.info("Received MQTT data request on %s", topic, extra={"file_only": True})
        if payload == "send-data":
            gvl.sendMqttData = True


def on_connect(client, userdata, flags, rc) -> None:
    global _connected, _consecutive_failures
    if rc == 0:
        _connected = True
        _consecutive_failures = 0
        logger.info("Connected to MQTT broker (rc=0); subscribing to %s", _ASK_TOPIC, extra={"file_only": True})
        client.subscribe(_ASK_TOPIC, 0)
    else:
        _connected = False
        _consecutive_failures += 1
        logger.error("MQTT connection refused with rc=%s", rc)


def on_disconnect(client, userdata, rc) -> None:
    global _connected
    _connected = False
    if rc != 0:
        logger.warning("Unexpected MQTT disconnection (rc=%s); will retry", rc)
    else:
        logger.info("MQTT client disconnected cleanly", extra={"file_only": True})


def on_message(client, obj, msg) -> None:
    try:
        payload = msg.payload.decode("utf-8")
        logger.debug("MQTT message on %s (qos=%s)", msg.topic, msg.qos)
        handle_message(msg.topic, payload)
    except Exception as exc:
        logger.error("Error handling MQTT message on %s: %s", msg.topic, exc)


def on_publish(client, obj, mid) -> None:
    logger.debug("MQTT message published (mid=%s)", mid)


def on_subscribe(client, obj, mid, granted_qos) -> None:
    logger.info("MQTT subscribed (mid=%s, qos=%s)", mid, granted_qos, extra={"file_only": True})


mqttc = _create_client()
mqttc.on_message = on_message
mqttc.on_connect = on_connect
mqttc.on_disconnect = on_disconnect
mqttc.on_publish = on_publish
mqttc.on_subscribe = on_subscribe

def _normalize_broker_host(server_url: str) -> str:
    """Extract hostname from server_url if a scheme (e.g. mqtts://) was provided."""
    raw = str(server_url).strip()
    if "://" in raw:
        parsed = urlparse(raw)
        if parsed.hostname:
            return parsed.hostname
    return raw.split("/")[0].split(":")[0].strip()

def _normalize_broker_host(server_url: str) -> str:
    """Extract hostname from server_url if a scheme (e.g. mqtts://) was provided."""
    raw = str(server_url).strip()
    if "://" in raw:
        parsed = urlparse(raw)
        if parsed.hostname:
            return parsed.hostname
    return raw.split("/")[0].split(":")[0].strip()


def connect(
    mqtt_cfg: Optional[Dict[str, Any]] = None,
    throttler: Optional[ErrorThrottler] = None,
) -> bool:
    """Attempt a non-blocking MQTT connection. Returns True if connect() succeeded."""
    global _loop_started, _last_attempt, _tls_configured, _consecutive_failures
    cfg = mqtt_cfg or gvl.mqtt_broker_details
    if not cfg:
        logger.error("MQTT configuration is not loaded")
        return False

    _last_attempt = time.monotonic()
    try:
        # Credentials and TLS MUST be configured before connect()
        if cfg.get("user"):
            mqttc.username_pw_set(cfg["user"], cfg.get("pass", ""))
        if cfg.get("use_tls") and not _tls_configured:
            mqttc.tls_set(tls_version=ssl.PROTOCOL_TLSv1_2)
            _tls_configured = True

        broker_host = _normalize_broker_host(cfg["server_url"])
        logger.info(
            "Connecting to MQTT broker %s:%s (tls=%s)",
            broker_host,
            cfg["port"],
            bool(cfg.get("use_tls")),
            extra={"file_only": True},
        )
        mqttc.connect(broker_host, int(cfg["port"]), keepalive=60)
        if not _loop_started:
            mqttc.loop_start()
            _loop_started = True
        _consecutive_failures = 0
        if throttler:
            throttler.clear(logger, "mqtt_connect", "MQTT broker connection restored")
        return True
    except Exception as exc:
        _consecutive_failures += 1
        logger.exception(
            "Unable to connect to MQTT broker %s:%s: %s",
            cfg.get("server_url"),
            cfg.get("port"),
            exc,
            extra={"file_only": True},
        )
        msg = f"MQTT connection failed ({type(exc).__name__})"
        if throttler:
            throttler.log_error(logger, "mqtt_connect", msg)
        else:
            logger.error(msg)
        return False


def _current_retry_delay(base_retry_seconds: float) -> float:
    """Return exponential backoff delay capped at _MAX_RETRY_SECONDS."""
    if _consecutive_failures <= 1:
        return float(base_retry_seconds)
    exponent = min(_consecutive_failures - 1, 5)
    return min(float(base_retry_seconds) * (2 ** exponent), max(float(base_retry_seconds), _MAX_RETRY_SECONDS))


def ensure_connected(
    mqtt_cfg: Dict[str, Any],
    retry_seconds: float,
    throttler: Optional[ErrorThrottler] = None,
) -> bool:
    """Retry MQTT connection if disconnected and backoff interval has elapsed."""
    if _connected:
        return True
    delay = _current_retry_delay(retry_seconds)
    if (time.monotonic() - _last_attempt) >= delay:
        return connect(mqtt_cfg, throttler=throttler)
    return False


def subscribe(topic: str) -> None:
    try:
        mqttc.subscribe(topic, 0)
    except Exception as exc:
        logger.error("Failed to subscribe to %s: %s", topic, exc)


def publish(topic: str, message: str) -> bool:
    """Publish a message to MQTT safely without crashing on disconnect."""
    if not _connected:
        logger.warning("Skipping MQTT publish to %s: broker not connected", topic)
        return False
    try:
        info = mqttc.publish(topic, message)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            logger.error("MQTT publish to %s failed with rc=%s", topic, info.rc)
            return False
        return True
    except Exception as exc:
        logger.error("MQTT publish exception on %s: %s", topic, exc)
        return False


def disconnect() -> None:
    """Stop the MQTT network loop and disconnect cleanly."""
    global _loop_started, _connected
    try:
        if _loop_started:
            mqttc.loop_stop()
            _loop_started = False
        mqttc.disconnect()
        _connected = False
    except Exception as exc:
        logger.warning("Error during MQTT disconnect: %s", exc)
