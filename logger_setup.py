"""Structured rotating logging and error-throttling utilities."""

import logging
from logging.handlers import RotatingFileHandler
import os
import sys
import threading
import time
from typing import Dict, Optional


LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
TERMINAL_FORMAT = "%(asctime)s | %(levelname)-8s | %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


class TerminalFilter(logging.Filter):
    """Allow only concise terminal-tagged INFO logs and non-file-only warnings/errors."""

    def filter(self, record: logging.LogRecord) -> bool:
        if getattr(record, "file_only", False):
            return False
        if record.levelno >= logging.WARNING:
            return True
        return bool(getattr(record, "terminal", False))


class TerminalFormatter(logging.Formatter):
    """Format concise single-line terminal messages without tracebacks."""

    def format(self, record: logging.LogRecord) -> str:
        saved_exc_info = record.exc_info
        saved_exc_text = record.exc_text
        record.exc_info = None
        record.exc_text = None
        try:
            msg = super().format(record)
        finally:
            record.exc_info = saved_exc_info
            record.exc_text = saved_exc_text
        return msg.splitlines()[0] if msg else ""


def setup_logging(log_cfg: dict) -> logging.Logger:
    """Configure root logger with rotating file output and console stream."""
    log_file = log_cfg["file"]
    log_dir = os.path.dirname(log_file)
    if log_dir:
        os.makedirs(log_dir, exist_ok=True)

    level = getattr(logging, log_cfg.get("level", "INFO").upper(), logging.INFO)
    root = logging.getLogger()
    root.setLevel(level)

    # Clear existing handlers to avoid duplicates on re-init in tests
    for handler in list(root.handlers):
        root.removeHandler(handler)
        try:
            handler.close()
        except Exception:
            pass

    file_formatter = logging.Formatter(fmt=LOG_FORMAT, datefmt=DATE_FORMAT)
    terminal_formatter = TerminalFormatter(fmt=TERMINAL_FORMAT, datefmt=DATE_FORMAT)

    file_handler = RotatingFileHandler(
        log_file,
        maxBytes=log_cfg["max_bytes"],
        backupCount=log_cfg["backup_count"],
        encoding="utf-8",
    )
    file_handler.setFormatter(file_formatter)
    file_handler.setLevel(level)

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(terminal_formatter)
    stream_handler.setLevel(level)
    stream_handler.addFilter(TerminalFilter())

    root.addHandler(file_handler)
    root.addHandler(stream_handler)
    return root


class ErrorThrottler:
    """Suppresses identical repeated error logs until cooldown elapses."""

    def __init__(self, cooldown_seconds: float = 300.0):
        self.cooldown_seconds = float(cooldown_seconds)
        self._last_logged: Dict[str, float] = {}
        self._suppressed_counts: Dict[str, int] = {}
        self._lock = threading.Lock()

    def log_error(
        self,
        logger: logging.Logger,
        key: str,
        message: str,
        level: int = logging.ERROR,
        extra: Optional[dict] = None,
    ) -> bool:
        """Log message if cooldown elapsed; otherwise increment suppressed count."""
        now = time.monotonic()
        with self._lock:
            last = self._last_logged.get(key)
            if last is None or (now - last) >= self.cooldown_seconds:
                suppressed = self._suppressed_counts.pop(key, 0)
                self._last_logged[key] = now
                suffix = f" (repeated {suppressed} times since last log)" if suppressed > 0 else ""
                logger.log(level, f"{message}{suffix}", extra=extra)
                return True
            self._suppressed_counts[key] = self._suppressed_counts.get(key, 0) + 1
            return False

    def clear(
        self,
        logger: Optional[logging.Logger],
        key: str,
        recovery_message: Optional[str] = None,
        extra: Optional[dict] = None,
    ) -> None:
        """Clear error state and optionally log recovery if the key was active."""
        with self._lock:
            was_active = key in self._last_logged
            suppressed = self._suppressed_counts.pop(key, 0)
            self._last_logged.pop(key, None)
        if was_active and logger and recovery_message:
            suffix = f" (after {suppressed} suppressed repeats)" if suppressed > 0 else ""
            logger.info(f"{recovery_message}{suffix}", extra=extra or {"terminal": True})
