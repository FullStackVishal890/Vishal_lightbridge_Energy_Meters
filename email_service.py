"""HTTPS email alert sender and bounded persistent-outbox worker for PLC connection events."""

from datetime import datetime, timedelta
import html
import logging
import queue
import threading
from typing import Any, Dict, List, Optional, Tuple, Union
from zoneinfo import ZoneInfo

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
    mode: str = "main",
) -> bool:
    """Send an HTML email via HTTPS POST using the configured email API contract.

    - Never logs passwords.
    - Blocks sending to production recipients in test mode (2.5f).
    - Requires explicit 2xx + valid JSON response without error indicators (2.5d).
    - Note (A11): The Octopus HTTP email API has no idempotency key; a timeout after
      server acceptance cannot be deduplicated by the API itself.
    """
    if not isinstance(email_cfg, dict):
        logger.warning("Email not sent: email configuration is missing")
        return False

    if str(mode).strip().lower() == "test":
        test_recipients = normalize_recipients(email_cfg.get("test_recipients"))
        if recipients is not None:
            req_recipients = normalize_recipients(recipients)
            if not test_recipients or req_recipients != test_recipients:
                logger.info("Blocked email send to non-test recipients in test mode", extra={"file_only": True})
                return False
        elif not test_recipients:
            logger.info("Skipping email send in test mode (no test_recipients configured)", extra={"file_only": True})
            return False
        recipients_csv = test_recipients
    else:
        recipients_csv = normalize_recipients(
            recipients if recipients is not None else email_cfg.get("recipients")
        )

    url = str(email_cfg.get("url") or "").strip()
    username = str(email_cfg.get("username") or "").strip()
    password = str(email_cfg.get("password") or "").strip()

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
        logger.error("Email API returned non-JSON HTTP %s response; cannot confirm delivery", resp.status_code)
        return False

    if data is None:
        logger.info("Email API returned HTTP %s with null JSON body; treating as delivered", resp.status_code, extra={"file_only": True})
        return True

    if not isinstance(data, dict):
        logger.error("Email API returned unexpected JSON type %s (HTTP %s); cannot confirm delivery", type(data).__name__, resp.status_code)
        return False

    if "success" in data and not bool(data.get("success")):
        logger.error("Email API returned success=%r", data.get("success"))
        return False
    status_val = str(data.get("status", "")).strip().lower()
    if status_val in ("error", "fail", "failed", "rejected"):
        logger.error("Email API returned status=%s", status_val)
        return False
    status_code = data.get("statusCode")
    if isinstance(status_code, (int, float)) and not isinstance(status_code, bool) and status_code >= 400:
        logger.error("Email API returned statusCode=%s", status_code)
        return False

    explicit_success = (
        data.get("success") is True
        or status_val in ("ok", "success", "sent", "queued", "accepted")
        or (isinstance(status_code, (int, float)) and not isinstance(status_code, bool) and 200 <= status_code < 300)
    )
    if not explicit_success:
        logger.error(
            "Email API returned HTTP %s without explicit success confirmation (keys=%s)",
            resp.status_code,
            sorted(data.keys()),
        )
        return False

    logger.info(
        "Email API confirmed delivery (HTTP %s, status=%r, success=%r)",
        resp.status_code,
        data.get("status"),
        data.get("success"),
        extra={"file_only": True},
    )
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


def build_plc_email_content(
    event: Dict[str, Any], kind: str, site_name: str = "Lightbridge"
) -> Tuple[str, str]:
    """Build (subject, html_body) using the Octopus HTML card layout for PLC connection events."""
    plc_name = str(event.get("plc_name") or "Unknown PLC")
    plc_id = str(event.get("plc_identifier") or "Unknown")
    disc_time = str(event.get("disconnected_time") or "")
    rec_time = str(event.get("reconnected_time") or "")

    site_label = str(site_name or "Lightbridge").strip() or "Lightbridge"
    site_upper = site_label.upper()
    esc_site = html.escape(site_label, quote=True)
    esc_name = html.escape(plc_name, quote=True)
    esc_id = html.escape(plc_id, quote=True)
    esc_disc = html.escape(disc_time, quote=True)

    if kind == "disconnection":
        subject = f"{site_upper} PLC ERROR ALERT - {plc_name} ({plc_id})"
        header_title = f"{esc_site} - PLC Communication Alert"
        banner_text = f"[{esc_site}] PLC {esc_name} ({esc_id}) has disconnected."
        detail_rows = (
            f"<tr><td><strong>Site</strong></td><td>{esc_site}</td></tr>"
            f"<tr><td><strong>PLC Name</strong></td><td>{esc_name}</td></tr>"
            f"<tr><td><strong>IP / Identifier</strong></td><td>{esc_id}</td></tr>"
            "<tr><td><strong>Status</strong></td><td>DISCONNECTED</td></tr>"
            f"<tr><td><strong>Event Time</strong></td><td>{esc_disc}</td></tr>"
        )
    elif kind == "reconnection":
        downtime = format_downtime(disc_time, rec_time)
        esc_rec = html.escape(rec_time, quote=True)
        esc_downtime = html.escape(downtime, quote=True)
        subject = f"{site_upper} PLC RECONNECTED - {plc_name} ({plc_id})"
        header_title = f"{esc_site} - PLC Communication Restored"
        banner_text = f"[{esc_site}] PLC {esc_name} ({esc_id}) has reconnected."
        detail_rows = (
            f"<tr><td><strong>Site</strong></td><td>{esc_site}</td></tr>"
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


def build_variable_alert_email_content(
    plc_name: str,
    plc_id: str,
    site_name: str,
    missing_vars: List[str],
    event_time: str,
    resolved: bool = False,
) -> Tuple[str, str]:
    """Build (subject, html_body) for missing/skipped PLC variable alerts."""
    site_label = str(site_name or "Lightbridge").strip() or "Lightbridge"
    site_upper = site_label.upper()
    esc_site = html.escape(site_label, quote=True)
    esc_name = html.escape(str(plc_name or "Unknown PLC"), quote=True)
    esc_id = html.escape(str(plc_id or "Unknown"), quote=True)
    esc_time = html.escape(str(event_time or ""), quote=True)

    if resolved:
        subject = f"{site_upper} PLC VARIABLES RESTORED - {plc_name} ({plc_id})"
        header_title = f"{esc_site} - PLC Data / Variable Alert Resolved"
        banner_text = f"[{esc_site}] All variables on PLC {esc_name} ({esc_id}) are reading normally again."
        detail_rows = (
            f"<tr><td><strong>Site</strong></td><td>{esc_site}</td></tr>"
            f"<tr><td><strong>PLC Name</strong></td><td>{esc_name}</td></tr>"
            f"<tr><td><strong>IP / Identifier</strong></td><td>{esc_id}</td></tr>"
            "<tr><td><strong>Status</strong></td><td>ALL VARIABLES OK</td></tr>"
            f"<tr><td><strong>Resolved Time</strong></td><td>{esc_time}</td></tr>"
        )
    else:
        sample = missing_vars[:15]
        extra_count = max(0, len(missing_vars) - len(sample))
        vars_summary = ", ".join(html.escape(v, quote=True) for v in sample)
        if extra_count:
            vars_summary += f" (+{extra_count} more)"
        subject = f"{site_upper} PLC VARIABLE ALERT - {plc_name} ({plc_id})"
        header_title = f"{esc_site} - PLC Data / Variable Read Alert"
        banner_text = f"[{esc_site}] PLC {esc_name} ({esc_id}) is connected, but {len(missing_vars)} variable(s) failed or were skipped."
        detail_rows = (
            f"<tr><td><strong>Site</strong></td><td>{esc_site}</td></tr>"
            f"<tr><td><strong>PLC Name</strong></td><td>{esc_name}</td></tr>"
            f"<tr><td><strong>IP / Identifier</strong></td><td>{esc_id}</td></tr>"
            "<tr><td><strong>Status</strong></td><td>MISSING / SKIPPED DATA</td></tr>"
            f"<tr><td><strong>Event Time</strong></td><td>{esc_time}</td></tr>"
            f"<tr><td><strong>Affected Variables</strong></td><td>{vars_summary or 'Unknown'}</td></tr>"
        )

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
    """Bounded worker + persistent SQLite email_outbox with exponential backoff and dedup (2.5)."""

    def __init__(
        self,
        email_cfg: Dict[str, Any],
        sqlite_store: Any,
        stop_event: Optional[threading.Event] = None,
        sender_fn: Any = send_email,
        on_event_updated: Optional[Any] = None,
        mode: str = "main",
        max_queue_size: int = 100,
        timezone_name: str = "Asia/Kolkata",
        site_name: str = "Lightbridge",
    ):
        self.email_cfg = dict(email_cfg or {})
        self.sqlite_store = sqlite_store
        self.stop_event = stop_event or threading.Event()
        self.sender_fn = sender_fn
        self.on_event_updated = on_event_updated
        self.mode = str(mode or "main").strip().lower()
        self.tz = ZoneInfo(timezone_name)
        self.site_name = str(site_name or "Lightbridge").strip()
        self._wake_queue: queue.Queue = queue.Queue(maxsize=max(1, int(max_queue_size)))
        self._worker_thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._in_flight_keys: set = set()

    def start(self) -> None:
        if self._worker_thread is not None and self._worker_thread.is_alive():
            return
        self._worker_thread = threading.Thread(
            target=self._worker_loop,
            name="email-outbox-worker",
            daemon=True,
        )
        self._worker_thread.start()

    def is_alive(self) -> bool:
        return self._worker_thread is not None and self._worker_thread.is_alive()

    def _effective_recipients(self) -> str:
        if self.mode == "test":
            return normalize_recipients(self.email_cfg.get("test_recipients"))
        return normalize_recipients(self.email_cfg.get("recipients"))

    def _enqueue_outbox_for_event(self, event: Dict[str, Any]) -> int:
        """Persist due email(s) for an event into SQLite email_outbox with deduplication."""
        if self.sqlite_store is None:
            return 0
        ev_uuid = str(event.get("event_uuid") or event.get("id") or f"{event.get('plc_identifier')}:{event.get('disconnected_time')}")
        recipients_csv = self._effective_recipients()
        if not recipients_csv:
            logger.warning("Email alert skipped for %s: no effective recipients configured (mode=%s)", ev_uuid, self.mode)
            return 0
        added = 0

        if not int(event.get("disconnection_email_sent") or 0):
            subject, body = build_plc_email_content(event, "disconnection", site_name=self.site_name)
            row_id = self.sqlite_store.enqueue_email(
                dedup_key=f"{ev_uuid}:disconnection",
                event_uuid=ev_uuid,
                kind="disconnection",
                subject=subject,
                html_body=body,
                recipients=recipients_csv,
            )
            if row_id is not None:
                added += 1
                logger.info(
                    "Email alert queued (disconnection) [outbox_id=%s, plc=%s, recipients=%s]",
                    row_id,
                    event.get("plc_name"),
                    recipients_csv,
                    extra={"file_only": True},
                )
            else:
                logger.debug("Email alert skipped (disconnection already queued for %s)", ev_uuid)

        if (
            event.get("status") == "connected"
            and int(event.get("disconnection_email_sent") or 0)
            and not int(event.get("reconnection_email_sent") or 0)
        ):
            subject, body = build_plc_email_content(event, "reconnection", site_name=self.site_name)
            row_id = self.sqlite_store.enqueue_email(
                dedup_key=f"{ev_uuid}:reconnection",
                event_uuid=ev_uuid,
                kind="reconnection",
                subject=subject,
                html_body=body,
                recipients=recipients_csv,
            )
            if row_id is not None:
                added += 1
                logger.info(
                    "Email alert queued (reconnection) [outbox_id=%s, plc=%s, recipients=%s]",
                    row_id,
                    event.get("plc_name"),
                    recipients_csv,
                    extra={"file_only": True},
                )
            else:
                logger.debug("Email alert skipped (reconnection already queued for %s)", ev_uuid)

        return added

    def _signal_worker(self) -> None:
        try:
            self._wake_queue.put_nowait(1)
        except queue.Full:
            # 2.5a: Full queue never loses notifications because rows are persisted in SQLite email_outbox
            pass

    def dispatch_event(self, event: Dict[str, Any]) -> bool:
        """Persist notification to SQLite email_outbox and wake the bounded worker."""
        self.start()
        self._enqueue_outbox_for_event(event)
        self._signal_worker()
        return True

    def dispatch_variable_alert(
        self,
        plc_id: str,
        plc_name: str,
        missing_vars: List[str],
        event_time: str,
        resolved: bool = False,
        incident_id: str = "",
    ) -> bool:
        """Persist a missing/skipped-variable alert or resolution email to email_outbox and wake worker."""
        if self.sqlite_store is None:
            return False
        recipients_csv = self._effective_recipients()
        if not recipients_csv:
            return False
        self.start()
        kind = "variable_resolved" if resolved else "variable_alert"
        dedup_key = f"var:{plc_id}:{incident_id}:{kind}"
        subject, body = build_variable_alert_email_content(
            plc_name=plc_name,
            plc_id=plc_id,
            site_name=self.site_name,
            missing_vars=missing_vars,
            event_time=event_time,
            resolved=resolved,
        )
        self.sqlite_store.enqueue_email(
            dedup_key=dedup_key,
            event_uuid=None,
            kind=kind,
            subject=subject,
            html_body=body,
            recipients=recipients_csv,
        )
        self._signal_worker()
        return True

    def retry_pending_events(self) -> int:
        """Seed outbox from any pending plc_connection_events and process due outbox rows."""
        self.start()
        count = 0
        if self.sqlite_store is not None:
            try:
                pending_events = self.sqlite_store.get_pending_plc_email_events()
                for ev in pending_events:
                    count += self._enqueue_outbox_for_event(ev)
            except Exception as exc:
                logger.error("Failed to query pending PLC email events: %s", exc)
        self._signal_worker()
        return count

    def _compute_backoff_seconds(self, attempts_done: int) -> float:
        base_delay = max(1.0, float(self.email_cfg.get("retry_delay_seconds", 2.0)))
        max_delay = 900.0
        return min(max_delay, base_delay * (2 ** max(0, attempts_done)))

    def _call_sender(self, subject: str, html_body: str, recipients: str) -> bool:
        try:
            return bool(self.sender_fn(self.email_cfg, subject, html_body, recipients=recipients, mode=self.mode))
        except TypeError:
            # Support legacy 3-arg test mocks
            return bool(self.sender_fn(self.email_cfg, subject, html_body))

    def process_due_once(self) -> int:
        """Process all due emails in email_outbox once. Returns number sent."""
        if self.sqlite_store is None:
            return 0
        sent_count = 0
        due_rows = self.sqlite_store.get_due_emails(limit=20)

        for row in due_rows:
            if self.stop_event.is_set():
                break
            dedup_key = row["dedup_key"]
            with self._lock:
                if dedup_key in self._in_flight_keys:
                    continue
                self._in_flight_keys.add(dedup_key)

            try:
                ok = self._call_sender(row["subject"], row["html_body"], row["recipients"])
                if ok:
                    self.sqlite_store.mark_email_sent(row["id"])
                    sent_count += 1
                    logger.info(
                        "Email sent (%s) [outbox_id=%s, recipients=%s]",
                        row["kind"],
                        row["id"],
                        row["recipients"],
                        extra={"terminal": True},
                    )
                    # Also update plc_connection_events if linked
                    if row.get("event_uuid"):
                        self._sync_event_email_flag(row["event_uuid"], row["kind"])
                else:
                    attempts_next = int(row["attempts"]) + 1
                    backoff = self._compute_backoff_seconds(int(row["attempts"]))
                    next_retry = (datetime.now(self.tz) + timedelta(seconds=backoff)).strftime("%Y-%m-%d %H:%M:%S")
                    logger.warning(
                        "Email send failed (%s) [outbox_id=%s, recipients=%s, attempt=%s, next_retry=%s]",
                        row["kind"],
                        row["id"],
                        row["recipients"],
                        attempts_next,
                        next_retry,
                        extra={"file_only": True},
                    )
                    # Keep status='pending' with capped backoff so outages/config fixes always recover
                    self.sqlite_store.mark_email_retry(
                        row["id"],
                        next_retry_at=next_retry,
                        last_error=f"Send failed on attempt {attempts_next}",
                        dead_letter=False,
                    )
            except Exception as exc:
                logger.error("Unexpected error processing outbox_id=%s: %s", row["id"], exc)
            finally:
                with self._lock:
                    self._in_flight_keys.discard(dedup_key)
        return sent_count

    def _sync_event_email_flag(self, event_uuid: str, kind: str) -> None:
        if kind not in ("disconnection", "reconnection") or self.sqlite_store is None:
            return
        try:
            pending = self.sqlite_store.get_pending_plc_email_events()
            for ev in pending:
                if str(ev.get("event_uuid") or ev.get("id")) == str(event_uuid):
                    self.sqlite_store.mark_plc_email_sent(ev["id"], kind)
                    if kind == "disconnection" and ev.get("status") == "connected" and not int(ev.get("reconnection_email_sent") or 0):
                        # Now enqueue the reconnection email since disconnection is sent
                        ev_copy = dict(ev)
                        ev_copy["disconnection_email_sent"] = 1
                        self._enqueue_outbox_for_event(ev_copy)
                    if self.on_event_updated is not None:
                        self.on_event_updated()
                    break
        except Exception as exc:
            logger.error("Failed updating plc_connection_events email flag for %s: %s", event_uuid, exc)

    def _worker_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                self.process_due_once()
            except Exception as exc:
                logger.error("Email outbox worker error: %s", exc)
            try:
                self._wake_queue.get(timeout=5.0)
            except queue.Empty:
                pass

    def wait_all(self, timeout: float = 5.0) -> None:
        """Process any immediately due emails and wait briefly for the worker thread."""
        try:
            self.process_due_once()
        except Exception:
            pass
        if self._worker_thread is not None and self._worker_thread.is_alive():
            self._worker_thread.join(timeout=timeout)
