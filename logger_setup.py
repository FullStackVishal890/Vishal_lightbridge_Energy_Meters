"""Structured rotating logging and error-throttling utilities."""

import logging
from logging.handlers import RotatingFileHandler
import os
import sys
import threading
import time
from typing import Dict, Optional


LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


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

    formatter = logging.Formatter(fmt=LOG_FORMAT, datefmt=DATE_FORMAT)

    file_handler = RotatingFileHandler(
        log_file,
        maxBytes=log_cfg["max_bytes"],
        backupCount=log_cfg["backup_count"],
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)
    file_handler.setLevel(level)

    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)
    stream_handler.setLevel(level)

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
    ) -> bool:
        """Log message if cooldown elapsed; otherwise increment suppressed count."""
        now = time.monotonic()
        with self._lock:
            last = self._last_logged.get(key)
            if last is None or (now - last) >= self.cooldown_seconds:
                suppressed = self._suppressed_counts.pop(key, 0)
                self._last_logged[key] = now
                suffix = f" (repeated {suppressed} times since last log)" if suppressed > 0 else ""
                logger.log(level, f"{message}{suffix}")
                return True
            self._suppressed_counts[key] = self._suppressed_counts.get(key, 0) + 1
            return False

    def clear(self, logger: Optional[logging.Logger], key: str, recovery_message: Optional[str] = None) -> None:
        """Clear error state and optionally log recovery if the key was active."""
        with self._lock:
            was_active = key in self._last_logged
            suppressed = self._suppressed_counts.pop(key, 0)
            self._last_logged.pop(key, None)
        if was_active and logger and recovery_message:
            suffix = f" (after {suppressed} suppressed repeats)" if suppressed > 0 else ""
            logger.info(f"{recovery_message}{suffix}")
