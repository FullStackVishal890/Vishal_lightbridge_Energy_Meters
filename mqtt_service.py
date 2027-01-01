"""Non-blocking MQTT client wrapper with TLS, bounded queue, freshness check, and health monitoring."""

from collections import deque
import logging
import os
import socket
import ssl
import threading
import time
from typing import Any, Deque, Dict, Optional, Tuple
from urllib.parse import urlparse

import paho.mqtt.client as mqtt

import gvl
from logger_setup import ErrorThrottler

logger = logging.getLogger(__name__)

_DEFAULT_ASK_TOPIC = "lightbridgeElectricMeters-ask"
_MAX_RETRY_SECONDS = 300
_MAX_QUEUE_SIZE = 20
_MAX_SNAPSHOT_AGE_SECONDS = 60.0

_connected = False
_loop_started = False
_tls_configured = False
_mode = "main"
_allow_read_requests = True
_configured_host = ""
_configured_port = 0
_ask_topic = _DEFAULT_ASK_TOPIC
_throttler: Optional[ErrorThrottler] = None
_client_lock = threading.Lock()
# Queue stores (topic, message, created_monotonic_ts) so stale snapshots are never sent as live (3a)
_publish_queue: Deque[Tuple[str, str, float]] = deque(maxlen=_MAX_QUEUE_SIZE)
_queue_lock = threading.Lock()
_send_req_lock = threading.Lock()
_reconnect_timestamps: Deque[float] = deque(maxlen=20)


def _normalize_broker_host(server_url: str) -> str:
    """Extract hostname from server_url if a scheme or port was provided."""
    raw = str(server_url).strip()
    if "://" in raw:
        parsed = urlparse(raw)
        if parsed.hostname:
            return parsed.hostname
    return raw.split("/")[0].split(":")[0].strip()


def _diagnose_connection_failure(host: str, port: int) -> str:
    """Best-effort failure reason for background logging (never called on acquisition thread)."""
    if not host:
        return "missing broker host"
    try:
        socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except socket.gaierror as exc:
        return f"DNS resolution failed (gaierror: {exc})"
    except OSError as exc:
        return f"address lookup failed ({exc})"
    return "broker unreachable or connection refused"


def _flush_queue() -> None:
    """Publish fresh queued messages when connected; drop stale snapshots (3a)."""
    now = time.monotonic()
    while True:
        with _queue_lock:
            if not _publish_queue or not _connected:
                return
            topic, message, created_ts = _publish_queue.popleft()
        if (now - created_ts) > _MAX_SNAPSHOT_AGE_SECONDS:
            logger.warning(
                "Dropped stale queued MQTT snapshot for %s (age=%.1fs > %.1fs)",
                topic,
                now - created_ts,
                _MAX_SNAPSHOT_AGE_SECONDS,
                extra={"file_only": True},
            )
            continue
        try:
            info = mqttc.publish(topic, message)
            if info.rc != mqtt.MQTT_ERR_SUCCESS:
                logger.warning("MQTT queued publish to %s failed with rc=%s", topic, info.rc)
        except Exception as exc:
            logger.warning("MQTT queued publish exception on %s: %s", topic, exc)


def handle_message(topic: str, payload: str) -> None:
    """Handle incoming MQTT requests. Read-only 'send-data' is allowed in isolated test mode (3b)."""
    if topic == _ask_topic:
        if payload == "send-data" and _allow_read_requests:
            logger.info("Received MQTT read-only data request on %s (mode=%s)", topic, _mode, extra={"file_only": True})
            with _send_req_lock:
                gvl.sendMqttData = True
        else:
            logger.info(
                "Ignoring MQTT command on %s in %s mode",
                topic,
                _mode,
                extra={"file_only": True},
            )


def consume_send_request() -> bool:
    """Atomically check and clear pending MQTT send-data request (A8)."""
    with _send_req_lock:
        if gvl.sendMqttData:
            gvl.sendMqttData = False
            return True
        return False


def _extract_rc(reason_code: Any) -> int:
    if hasattr(reason_code, "value"):
        return int(reason_code.value)
    try:
        return int(reason_code)
    except (TypeError, ValueError):
        return 1


def on_connect(client, userdata, flags, reason_code, properties=None) -> None:
    global _connected
    rc = _extract_rc(reason_code)
    cid = getattr(client, "_client_id", b"").decode("utf-8", errors="ignore")
    logger.info(
        "MQTT on_connect: client_id=%s rc=%s reason=%s",
        cid,
        rc,
        reason_code,
        extra={"file_only": True},
    )
    if rc == 0:
        was_connected = _connected
        _connected = True
        _reconnect_timestamps.append(time.monotonic())
        if _throttler:
            _throttler.clear(
                logger,
                "mqtt_connect",
                f"Connected to MQTT broker {_configured_host}:{_configured_port}",
            )
            _throttler.clear(logger, "mqtt_disconnect")
        if not was_connected:
            logger.info(
                "Connected to MQTT broker %s:%s (subscribing to %s)",
                _configured_host,
                _configured_port,
                _ask_topic,
                extra={"terminal": True},
            )
        client.subscribe(_ask_topic, 0)
        _flush_queue()
    else:
        _connected = False
        msg = f"MQTT connection failed to {_configured_host}:{_configured_port} (rc={rc}, reason={reason_code})"
        if _throttler:
            _throttler.log_error(logger, "mqtt_connect", msg)
        else:
            logger.error(msg)


def on_disconnect(client, userdata, *args) -> None:
    global _connected
    _connected = False
    reason_code = args[1] if len(args) >= 2 else (args[0] if args else 0)
    rc = _extract_rc(reason_code)
    cid = getattr(client, "_client_id", b"").decode("utf-8", errors="ignore")
    logger.warning(
        "MQTT on_disconnect: client_id=%s rc=%s reason=%s",
        cid,
        rc,
        reason_code,
        extra={"file_only": True},
    )
    if rc != 0:
        msg = f"MQTT disconnected from {_configured_host}:{_configured_port} (rc={rc}, reason={reason_code}); reconnecting in background"
        if _throttler:
            _throttler.log_error(logger, "mqtt_disconnect", msg, level=logging.WARNING)
        else:
            logger.warning(msg)
    else:
        logger.info("MQTT client disconnected cleanly", extra={"file_only": True})


def on_message(client, userdata, msg) -> None:
    try:
        payload = msg.payload.decode("utf-8")
        logger.debug("MQTT message on %s (qos=%s)", msg.topic, msg.qos)
        handle_message(msg.topic, payload)
    except Exception as exc:
        logger.error("Error handling MQTT message on %s: %s", msg.topic, exc)


def on_publish(client, userdata, mid, reason_code=None, properties=None) -> None:
    logger.debug("MQTT message published (mid=%s)", mid)


def on_subscribe(client, userdata, mid, granted_qos, properties=None) -> None:
    logger.info("MQTT subscribed (mid=%s)", mid, extra={"file_only": True})


def on_log(client, userdata, level, buf) -> None:
    """Rate-limit background connection errors from paho's network thread."""
    if "Connection failed" in str(buf) or level == mqtt.MQTT_LOG_ERR:
        reason = _diagnose_connection_failure(_configured_host, _configured_port)
        msg = f"MQTT connection failed to {_configured_host}:{_configured_port}: {reason}"
        if _throttler:
            _throttler.log_error(logger, "mqtt_connect", msg)
        else:
            logger.error(msg)


def _create_client(client_id: Optional[str] = None) -> mqtt.Client:
    cid = (client_id or "").strip() or f"lightbridge_em_{os.getpid()}_{int(time.time())}"
    if hasattr(mqtt, "CallbackAPIVersion"):
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=cid)
    else:
        client = mqtt.Client(client_id=cid)
    if hasattr(client, "reconnect_delay_set"):
        client.reconnect_delay_set(min_delay=1, max_delay=_MAX_RETRY_SECONDS)
    client.on_message = on_message
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_publish = on_publish
    client.on_subscribe = on_subscribe
    client.on_log = on_log
    return client


mqttc = _create_client()


def connect(
    mqtt_cfg: Optional[Dict[str, Any]] = None,
    throttler: Optional[ErrorThrottler] = None,
) -> bool:
    """Start non-blocking background MQTT connection (connect_async + loop_start)."""
    global mqttc, _loop_started, _tls_configured, _mode, _allow_read_requests, _configured_host, _configured_port, _ask_topic, _throttler
    cfg = mqtt_cfg or gvl.mqtt_broker_details
    if not cfg:
        logger.error("MQTT configuration is not loaded")
        return False

    with _client_lock:
        _throttler = throttler
        _mode = str(cfg.get("mode") or "main").strip().lower()
        broker_host = _normalize_broker_host(cfg.get("host", ""))
        port = int(cfg["port"])
        _configured_host = broker_host
        _configured_port = port
        _ask_topic = str(cfg.get("ask_topic") or _DEFAULT_ASK_TOPIC).strip()
        pub_topic = str(cfg.get("topic") or "").strip()

        if _mode == "test" and (not _ask_topic.startswith("test/") or (pub_topic and not pub_topic.startswith("test/"))):
            logger.error("Refusing to start MQTT in test mode without 'test/' topic prefix")
            _allow_read_requests = False
            return False

        # 3b: Allow read-only 'send-data' requests in isolated test mode
        _allow_read_requests = True

        desired_cid = str(cfg.get("client_id") or "").strip()
        if desired_cid and getattr(mqttc, "_client_id", b"").decode("utf-8", errors="ignore") != desired_cid:
            if _loop_started:
                try:
                    mqttc.loop_stop()
                except Exception:
                    pass
                _loop_started = False
            _tls_configured = False
            mqttc = _create_client(desired_cid)

        try:
            if cfg.get("user"):
                mqttc.username_pw_set(cfg["user"], cfg.get("pass", ""))
            if cfg.get("use_tls") and not _tls_configured:
                ca_cert = str(cfg.get("ca_cert") or "").strip() or None
                tls_version = getattr(ssl, "PROTOCOL_TLS_CLIENT", ssl.PROTOCOL_TLSv1_2)
                if ca_cert:
                    mqttc.tls_set(ca_certs=ca_cert, tls_version=tls_version)
                else:
                    mqttc.tls_set(tls_version=tls_version)
                _tls_configured = True

            logger.info(
                "Starting background MQTT client for %s:%s (tls=%s)",
                broker_host,
                port,
                bool(cfg.get("use_tls")),
                extra={"file_only": True},
            )
            mqttc.connect_async(broker_host, port, keepalive=60)
            if not _loop_started:
                mqttc.loop_start()
                _loop_started = True
            return True
        except Exception as exc:
            msg = f"MQTT setup failed for {broker_host}:{port} ({type(exc).__name__}: {exc})"
            if throttler:
                throttler.log_error(logger, "mqtt_connect", msg)
            else:
                logger.error(msg)
            return False


def ensure_connected(
    mqtt_cfg: Dict[str, Any],
    retry_seconds: float,
    throttler: Optional[ErrorThrottler] = None,
) -> bool:
    """Non-blocking status check; paho loop_start handles reconnects in background."""
    if not _loop_started:
        return connect(mqtt_cfg, throttler=throttler)
    return _connected


def check_health(throttler: Optional[ErrorThrottler] = None) -> bool:
    """Detect rapid MQTT reconnect loops (A5) and log a throttled warning."""
    now = time.monotonic()
    recent = [ts for ts in _reconnect_timestamps if (now - ts) <= 60.0]
    if len(recent) >= 5:
        msg = f"MQTT reconnect loop detected ({len(recent)} connects in last 60s; check client_id uniqueness)"
        if throttler:
            throttler.log_error(logger, "mqtt_reconnect_loop", msg, level=logging.WARNING)
        else:
            logger.warning(msg)
        return False
    return _connected


def publish(topic: str, message: str, snapshot_ts: Optional[float] = None) -> bool:
    """Queue or publish a message without blocking; stale snapshots are expired on flush (3a)."""
    if _mode == "test" and not str(topic).startswith("test/"):
        logger.error("Blocked non-test MQTT publish to %s in test mode", topic)
        return False
    ts = snapshot_ts if snapshot_ts is not None else time.monotonic()
    if not _connected:
        with _queue_lock:
            dropped = len(_publish_queue) == _publish_queue.maxlen
            _publish_queue.append((topic, message, ts))
        msg = f"MQTT broker {_configured_host}:{_configured_port} not connected; queued publish (queue_size={len(_publish_queue)})"
        if dropped:
            msg += " [oldest dropped]"
        if _throttler:
            _throttler.log_error(logger, "mqtt_publish_offline", msg, level=logging.WARNING)
        else:
            logger.warning(msg)
        return False

    try:
        _flush_queue()
        info = mqttc.publish(topic, message)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            logger.warning("MQTT publish to %s failed with rc=%s", topic, info.rc)
            return False
        return True
    except Exception as exc:
        logger.warning("MQTT publish exception on %s: %s", topic, exc)
        return False


def is_connected() -> bool:
    return _connected


def disconnect() -> None:
    """Stop the MQTT network loop and disconnect cleanly."""
    global _loop_started, _connected
    with _client_lock:
        try:
            mqttc.disconnect()
        except Exception:
            pass
        try:
            if _loop_started:
                mqttc.loop_stop()
                _loop_started = False
        except Exception as exc:
            logger.warning("Error during MQTT disconnect: %s", exc)
        _connected = False
