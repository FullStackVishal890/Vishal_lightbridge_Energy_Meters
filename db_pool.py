"""Lazy MySQL connection pool factory with liveness checks and client/session timeouts."""

from contextlib import contextmanager
import logging
import threading
from typing import Any, Dict, Iterator, Optional

import mysql.connector
from mysql.connector import pooling

logger = logging.getLogger(__name__)


class MySQLPoolManager:
    """Manages a lazy, small, thread-safe MySQLConnectionPool for a single MySQL config."""

    def __init__(self, mysql_cfg: Dict[str, Any]):
        self.mysql_cfg = dict(mysql_cfg)
        self._lock = threading.Lock()
        self._pool: Optional[pooling.MySQLConnectionPool] = None
        self._pool_seq = 0

    @property
    def is_initialized(self) -> bool:
        with self._lock:
            return self._pool is not None

    def _create_pool(self) -> pooling.MySQLConnectionPool:
        self._pool_seq += 1
        pool_size = max(1, min(int(self.mysql_cfg.get("pool_size", 3)), 10))
        connect_timeout = int(self.mysql_cfg.get("connect_timeout_seconds", 10))
        pool = pooling.MySQLConnectionPool(
            pool_name=f"lightbridge_mysql_pool_{self._pool_seq}",
            pool_size=pool_size,
            pool_reset_session=True,
            host=self.mysql_cfg["host"],
            port=int(self.mysql_cfg["port"]),
            user=self.mysql_cfg["user"],
            password=self.mysql_cfg["password"],
            database=self.mysql_cfg["database"],
            connection_timeout=connect_timeout,
            autocommit=False,
        )
        logger.info(
            "Initialized MySQL connection pool (db=%s, pool_size=%d, connect_timeout=%ss)",
            self.mysql_cfg["database"],
            pool_size,
            connect_timeout,
            extra={"file_only": True},
        )
        return pool

    def _get_or_create_pool(self) -> pooling.MySQLConnectionPool:
        with self._lock:
            if self._pool is None:
                self._pool = self._create_pool()
            return self._pool

    def reset_pool(self) -> None:
        """Discard the current pool so the next borrow creates fresh connections."""
        with self._lock:
            self._pool = None

    def _apply_session_timeouts(self, conn: Any) -> None:
        """Apply client-side socket and MySQL session read/write timeouts to a borrowed connection."""
        read_timeout = int(self.mysql_cfg.get("read_timeout_seconds", 15))
        write_timeout = int(self.mysql_cfg.get("write_timeout_seconds", 15))
        rw_timeout = max(read_timeout, write_timeout)

        # Client-side socket timeout on underlying MySQLSocket / Python socket if available
        raw_cnx = getattr(conn, "_cnx", conn)
        sock_obj = getattr(raw_cnx, "_socket", None)
        if sock_obj is not None:
            if hasattr(sock_obj, "set_connection_timeout"):
                try:
                    sock_obj.set_connection_timeout(rw_timeout)
                except Exception:
                    pass
            py_sock = getattr(sock_obj, "sock", None)
            if py_sock is not None and hasattr(py_sock, "settimeout"):
                try:
                    py_sock.settimeout(float(rw_timeout))
                except Exception:
                    pass

        cur = conn.cursor()
        try:
            cur.execute(
                "SET SESSION net_read_timeout = %s, net_write_timeout = %s",
                (read_timeout, write_timeout),
            )
        finally:
            cur.close()

    def _close_quietly(self, conn: Any) -> None:
        raw_cnx = getattr(conn, "_cnx", None)
        if raw_cnx is not None:
            try:
                raw_cnx.disconnect()
            except Exception:
                pass
        try:
            conn.close()
        except Exception:
            pass

    def _ensure_alive(self, conn: Any) -> Any:
        """Verify borrowed connection is alive; if stale, reset pool and borrow a fresh one."""
        try:
            if not conn.is_connected():
                raise mysql.connector.InterfaceError("Connection is not connected")
            conn.ping(reconnect=False, attempts=1, delay=0)
            return conn
        except mysql.connector.Error:
            self._close_quietly(conn)
            self.reset_pool()
            fresh_pool = self._get_or_create_pool()
            fresh_conn = fresh_pool.get_connection()
            try:
                fresh_conn.ping(reconnect=False, attempts=1, delay=0)
                return fresh_conn
            except Exception:
                self._close_quietly(fresh_conn)
                raise

    @contextmanager
    def borrow_connection(self) -> Iterator[Any]:
        """Borrow a live, timeout-configured MySQL connection and always return/close it."""
        pool = self._get_or_create_pool()
        conn = pool.get_connection()
        broken = False
        try:
            conn = self._ensure_alive(conn)
            self._apply_session_timeouts(conn)
            yield conn
        except (mysql.connector.InterfaceError, mysql.connector.OperationalError):
            broken = True
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            if broken or not conn.is_connected():
                self._close_quietly(conn)
                self.reset_pool()
            else:
                try:
                    conn.close()
                except Exception:
                    pass


def get_mysql_pool(mysql_cfg: Dict[str, Any]) -> MySQLPoolManager:
    """Factory method returning a lazy MySQLPoolManager configured from .env / config.json."""
    return MySQLPoolManager(mysql_cfg)
