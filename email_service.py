"""HTTPS email alert sender and background retry manager for PLC connection events."""

from datetime import datetime
import html
import logging
import threading
from typing import Any, Dict, List, Optional, Tuple, Union

import requests

logger = logging.getLogger(__name__)


def normalize_recipients(recipients: Union[str, List[str], None]) -> str:
    """Normalize recipients from a list or comma-separated string into a comma-separated string."""
    if recipients is None:
        return ""
    if isinstance(recipients, str):
        items = [part.strip() for part in recipients.split(",") if part.strip()]
    elif isinstance(recipients, (list, tuple)):
        items = [str(part).strip() for part in recipients if str(part).strip()]
    else:
        return ""
    return ",".join(items)


def get_missing_email_keys(email_cfg: Optional[Dict[str, Any]]) -> List[str]:
    """Return list of missing required email config keys without exposing any values."""
    if not isinstance(email_cfg, dict):
        return ["url", "username", "password", "recipients"]
    missing: List[str] = []
    for key in ("url", "username", "password"):
        val = email_cfg.get(key)
        if not isinstance(val, str) or not val.strip():
            missing.append(key)
    if not normalize_recipients(email_cfg.get("recipients")):
        missing.append("recipients")
    return missing


def send_email(
    email_cfg: Optional[Dict[str, Any]],
    subject: str,
    html_body: str,
    recipients: Union[str, List[str], None] = None,
) -> bool:
    """Send an HTML email via HTTPS POST using the configured email API contract.

    Never logs passwords. Returns True only on a confirmed successful response.
    """
    if not isinstance(email_cfg, dict):
        logger.warning("Email not sent: email configuration is missing")
        return False

    url = str(email_cfg.get("url") or "").strip()
    username = str(email_cfg.get("username") or "").strip()
    password = str(email_cfg.get("password") or "").strip()
    recipients_csv = normalize_recipients(
        recipients if recipients is not None else email_cfg.get("recipients")
    )

    if not url or not username or not password or not recipients_csv:
        missing = get_missing_email_keys({**email_cfg, "recipients": recipients_csv})
        logger.warning("Email not sent: missing config key(s): %s", ", ".join(missing))
        return False

    timeout_seconds = float(email_cfg.get("timeout_seconds", 15.0))
    payload = {
        "quantumEmailAlert": True,
        "username": username,
        "password": password,
        "emailSubject": str(subject),
        "emailBody": str(html_body),
        "recipients": recipients_csv,
    }

    try:
        resp = requests.post(url, json=payload, timeout=timeout_seconds)
    except Exception as exc:
        logger.error("Email POST failed (%s): %s", type(exc).__name__, exc)
        return False

    if not (200 <= resp.status_code < 300):
        logger.error("Email POST returned non-2xx status: HTTP %s", resp.status_code)
        return False

    try:
        data = resp.json()
    except ValueError:
        data = None

    if isinstance(data, dict):
        if data.get("success") is False:
            logger.error("Email API returned success=false")
            return False
        status_val = str(data.get("status", "")).strip().lower()
        if status_val in ("error", "fail", "failed"):
            logger.error("Email API returned status=%s", status_val)
            return False
        status_code = data.get("statusCode")
        if isinstance(status_code, (int, float)) and not isinstance(status_code, bool) and status_code >= 400:
            logger.error("Email API returned statusCode=%s", status_code)
            return False

    return True


def format_downtime(disconnected_time: str, reconnected_time: str) -> str:
    """Format elapsed downtime between two YYYY-MM-DD HH:MM:SS timestamps."""
    try:
        start_dt = datetime.strptime(disconnected_time, "%Y-%m-%d %H:%M:%S")
        end_dt = datetime.strptime(reconnected_time, "%Y-%m-%d %H:%M:%S")
        total_seconds = max(0, int((end_dt - start_dt).total_seconds()))
    except (TypeError, ValueError):
        return "unknown"

    days, rem = divmod(total_seconds, 86400)
    hours, rem = divmod(rem, 3600)
    minutes, seconds = divmod(rem, 60)
    parts: List[str] = []
    if days:
        parts.append(f"{days}d")
    if hours:
        parts.append(f"{hours}h")
    if minutes:
        parts.append(f"{minutes}m")
    if seconds or not parts:
        parts.append(f"{seconds}s")
    return " ".join(parts)


def build_plc_email_content(event: Dict[str, Any], kind: str) -> Tuple[str, str]:
    """Build (subject, html_body) using the Octopus HTML card layout for PLC connection events."""
    plc_name = str(event.get("plc_name") or "Unknown PLC")
    plc_id = str(event.get("plc_identifier") or "Unknown")
    disc_time = str(event.get("disconnected_time") or "")
    rec_time = str(event.get("reconnected_time") or "")

    esc_name = html.escape(plc_name, quote=True)
    esc_id = html.escape(plc_id, quote=True)
    esc_disc = html.escape(disc_time, quote=True)

    if kind == "disconnection":
        subject = f"[ALERT] PLC Disconnected: {plc_name} ({plc_id})"
        header_title = "PLC Communication Alert"
        banner_text = f"PLC {esc_name} ({esc_id}) has disconnected."
        detail_rows = (
            f"<tr><td><strong>PLC Name</strong></td><td>{esc_name}</td></tr>"
            f"<tr><td><strong>IP / Identifier</strong></td><td>{esc_id}</td></tr>"
            "<tr><td><strong>Status</strong></td><td>DISCONNECTED</td></tr>"
            f"<tr><td><strong>Event Time</strong></td><td>{esc_disc}</td></tr>"
        )
    elif kind == "reconnection":
        downtime = format_downtime(disc_time, rec_time)
        esc_rec = html.escape(rec_time, quote=True)
        esc_downtime = html.escape(downtime, quote=True)
        subject = f"[RESOLVED] PLC Reconnected: {plc_name} ({plc_id})"
        header_title = "PLC Communication Restored"
        banner_text = f"PLC {esc_name} ({esc_id}) has reconnected."
        detail_rows = (
            f"<tr><td><strong>PLC Name</strong></td><td>{esc_name}</td></tr>"
            f"<tr><td><strong>IP / Identifier</strong></td><td>{esc_id}</td></tr>"
            "<tr><td><strong>Status</strong></td><td>RECONNECTED</td></tr>"
            f"<tr><td><strong>Disconnected Time</strong></td><td>{esc_disc}</td></tr>"
            f"<tr><td><strong>Reconnected Time</strong></td><td>{esc_rec}</td></tr>"
            f"<tr><td><strong>Downtime Duration</strong></td><td>{esc_downtime}</td></tr>"
        )
    else:
        raise ValueError(f"Unsupported email kind: {kind!r}")

    body = (
        "<html><head><meta charset='utf-8'></head><body>"
        "<table id='octopus-table' border='1' bordercolor='#fff' cellspacing='0' cellpadding='15' style='border-radius:15px'>"
        f"<tr style='background-color:black;color:#fff' class='tableheader'><th colspan='2'>{header_title}</th></tr>"
        f"<tr><td colspan='2' style='background-color:orange;color:#fff'><b>{banner_text}</b></td></tr>"
        f"{detail_rows}"
        "</table>"
        "<br/><br/><img id='kidsImg' style='width:300px;height:auto;align:center;' src='https://www.octopus-automation.com/apps/eqi/images/kids.png'/>"
        "&nbsp; &nbsp; <img id='logoImg' src='https://www.octopus-automation.com/apps/eqi/images/octopus-logo-dark-hoh.png' style='width:150px;height:auto;align:center;'/>"
        "<h5>'CLEANER ENVIRONMENT FOR FUTURE GENERATIONS'</h5>"
        "<span class='smallText lighText' style='font-size:.9em;color:grey;'>This is an automated email from the Octopus system. Please do not reply to this email.</span>"
        "</body></html>"
    )
    return subject, body


class EmailAlertManager:
    """Dispatches PLC disconnection/reconnection emails in background threads with per-event locking."""

    def __init__(
        self,
        email_cfg: Dict[str, Any],
        sqlite_store: Any,
        stop_event: Optional[threading.Event] = None,
        sender_fn: Any = send_email,
        on_event_updated: Optional[Any] = None,
    ):
        self.email_cfg = dict(email_cfg or {})
        self.sqlite_store = sqlite_store
        self.stop_event = stop_event or threading.Event()
        self.sender_fn = sender_fn
        self.on_event_updated = on_event_updated
        self._lock = threading.Lock()
        self._in_flight: set = set()
        self._threads: List[threading.Thread] = []

    def _send_with_retries(self, subject: str, html_body: str, plc_name: str, kind: str) -> bool:
        max_retries = max(1, int(self.email_cfg.get("max_retries", 3)))
        retry_delay = max(0.0, float(self.email_cfg.get("retry_delay_seconds", 2.0)))

        for attempt in range(1, max_retries + 1):
            if self.stop_event.is_set():
                return False
            ok = self.sender_fn(self.email_cfg, subject, html_body)
            if ok:
                logger.info(
                    "Email sent (%s) for PLC %s on attempt %d/%d",
                    kind,
                    plc_name,
                    attempt,
                    max_retries,
                    extra={"terminal": True},
                )
                return True
            logger.warning(
                "Email attempt %d/%d failed (%s) for PLC %s",
                attempt,
                max_retries,
                kind,
                plc_name,
                extra={"file_only": True},
            )
            if attempt < max_retries and retry_delay > 0:
                if self.stop_event.wait(timeout=retry_delay):
                    return False

        logger.error(
            "Email failed after %d attempt(s) (%s) for PLC %s; keeping pending for later retry",
            max_retries,
            kind,
            plc_name,
            extra={"terminal": True},
        )
        return False

    def _process_event(self, event_key: Any, initial_event: Dict[str, Any]) -> None:
        try:
            event = dict(initial_event)
            event_id = event.get("id")
            plc_name = str(event.get("plc_name") or event.get("plc_identifier") or "Unknown")

            # Always send disconnection email before reconnection email
            if not int(event.get("disconnection_email_sent") or 0):
                subject, body = build_plc_email_content(event, "disconnection")
                if self._send_with_retries(subject, body, plc_name, "disconnection"):
                    event["disconnection_email_sent"] = 1
                    initial_event["disconnection_email_sent"] = 1
                    if event_id is not None and self.sqlite_store is not None:
                        try:
                            self.sqlite_store.mark_plc_email_sent(event_id, "disconnection")
                            logger.info(
                                "DB updated: disconnection_email_sent=1 for event id=%s (%s)",
                                event_id,
                                plc_name,
                                extra={"file_only": True},
                            )
                            if self.on_event_updated is not None:
                                self.on_event_updated()
                        except Exception as exc:
                            logger.error(
                                "DB update failed marking disconnection_email_sent for event id=%s: %s",
                                event_id,
                                exc,
                            )

            # Re-check DB in case PLC reconnected while disconnection email was in flight
            if event_id is not None and self.sqlite_store is not None:
                try:
                    pending_rows = self.sqlite_store.get_pending_plc_email_events()
                    for row in pending_rows:
                        if row.get("id") == event_id:
                            event = dict(row)
                            break
                except Exception as exc:
                    logger.error("DB read failed re-checking event id=%s: %s", event_id, exc)

            if (
                event.get("status") == "connected"
                and int(event.get("disconnection_email_sent") or 0)
                and not int(event.get("reconnection_email_sent") or 0)
            ):
                subject, body = build_plc_email_content(event, "reconnection")
                if self._send_with_retries(subject, body, plc_name, "reconnection"):
                    event["reconnection_email_sent"] = 1
                    if event_id is not None and self.sqlite_store is not None:
                        try:
                            self.sqlite_store.mark_plc_email_sent(event_id, "reconnection")
                            logger.info(
                                "DB updated: reconnection_email_sent=1 for event id=%s (%s)",
                                event_id,
                                plc_name,
                                extra={"file_only": True},
                            )
                            if self.on_event_updated is not None:
                                self.on_event_updated()
                        except Exception as exc:
                            logger.error(
                                "DB update failed marking reconnection_email_sent for event id=%s: %s",
                                event_id,
                                exc,
                            )
        finally:
            with self._lock:
                self._in_flight.discard(event_key)

    def dispatch_event(self, event: Dict[str, Any]) -> bool:
        """Start a background thread for this event unless a send for the same event is already running."""
        event_id = event.get("id")
        if event_id is not None:
            event_key: Any = ("event", int(event_id))
        else:
            event_key = (
                "mem",
                str(event.get("plc_identifier") or ""),
                str(event.get("status") or ""),
                str(event.get("disconnected_time") or ""),
                str(event.get("reconnected_time") or ""),
            )

        with self._lock:
            if event_key in self._in_flight:
                return False
            self._in_flight.add(event_key)
            self._threads = [t for t in self._threads if t.is_alive()]
            t = threading.Thread(
                target=self._process_event,
                args=(event_key, event),
                name=f"plc-email-{event_id if event_id is not None else 'mem'}",
                daemon=True,
            )
            self._threads.append(t)
            t.start()
            return True

    def retry_pending_events(self) -> int:
        """Dispatch background sends for all pending events in SQLite. Returns count started."""
        if self.sqlite_store is None:
            return 0
        try:
            pending = self.sqlite_store.get_pending_plc_email_events()
        except Exception as exc:
            logger.error("Failed to query pending PLC email events from DB: %s", exc)
            return 0

        started = 0
        for event in pending:
            if self.dispatch_event(event):
                started += 1
        return started

    def wait_all(self, timeout: float = 5.0) -> None:
        """Wait briefly for active email threads (used in tests and clean shutdown)."""
        with self._lock:
            threads = list(self._threads)
        for t in threads:
            if t.is_alive():
                t.join(timeout=timeout)
