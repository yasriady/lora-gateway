"""Persistent FIFO delivery queue for LoRa gateway payloads."""

from __future__ import annotations

import json
import logging
import sqlite3
import threading
import time
from collections.abc import Mapping
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any

import requests


logger = logging.getLogger(__name__)

DEFAULT_MAX_BACKOFF_S = 60.0
DEFAULT_CIRCUIT_THRESHOLD = 3


class _DeliveryKind(str, Enum):
    OK = "ok"
    NETWORK = "network"
    HTTP = "http"
    PAYLOAD = "payload"


def _summarize_network_error(exc: BaseException) -> str:
    """Return a one-line reason for expected connectivity failures."""
    text = str(exc).lower()
    if (
        "name resolution" in text
        or "failed to resolve" in text
        or "nameresolutionerror" in text
        or getattr(exc, "errno", None) == -3
    ):
        return "DNS lookup failed"
    if isinstance(exc, requests.exceptions.ConnectTimeout) or "connect timeout" in text:
        return "connect timeout"
    if isinstance(exc, requests.exceptions.ReadTimeout) or "read timeout" in text:
        return "read timeout"
    if "timed out" in text:
        return "timed out"
    if "connection refused" in text:
        return "connection refused"
    if "network is unreachable" in text:
        return "network unreachable"
    return type(exc).__name__


class DataManager:
    """Persist gateway packets and deliver them to an HTTP endpoint in FIFO order.

    Args:
        database_path: Path to the SQLite database used as the persistent queue.
        server_url: HTTP endpoint that accepts packet JSON via POST.
        retry_interval: Base delay between delivery attempts, in seconds.
        request_timeout: HTTP request timeout in seconds.
        headers: Optional HTTP headers sent with every delivery request.
        max_backoff: Upper bound for exponential backoff after network errors.
        circuit_threshold: Consecutive network failures before delivery pauses
            at the current backoff and stops being woken by new enqueues.
    """

    def __init__(
        self,
        database_path: str | Path,
        server_url: str,
        retry_interval: float = 5.0,
        request_timeout: float = 10.0,
        headers: Mapping[str, str] | None = None,
        max_backoff: float = DEFAULT_MAX_BACKOFF_S,
        circuit_threshold: int = DEFAULT_CIRCUIT_THRESHOLD,
    ) -> None:
        """Initialize the persistent queue without starting the sender thread.

        Args:
            database_path: Path to the SQLite database file.
            server_url: HTTP endpoint for packet delivery.
            retry_interval: Base delay between sender-loop iterations in seconds.
            request_timeout: HTTP POST timeout in seconds.
            headers: Optional HTTP headers sent with every delivery request.
            max_backoff: Maximum network-error backoff in seconds.
            circuit_threshold: Failures before the sender treats the network
                as unreachable and cools down without enqueue wake-ups.

        Raises:
            ValueError: If an interval, timeout, or threshold is not valid.
            sqlite3.Error: If the SQLite database cannot be initialized.
        """
        if retry_interval <= 0:
            raise ValueError("retry_interval must be greater than zero")
        if request_timeout <= 0:
            raise ValueError("request_timeout must be greater than zero")
        if max_backoff < retry_interval:
            raise ValueError("max_backoff must be greater than or equal to retry_interval")
        if circuit_threshold < 1:
            raise ValueError("circuit_threshold must be at least 1")

        self._database_path = Path(database_path)
        self._server_url = server_url
        self._retry_interval = retry_interval
        self._request_timeout = request_timeout
        self._max_backoff = max_backoff
        self._circuit_threshold = circuit_threshold
        self._headers = dict(headers) if headers is not None else {}
        self._lock = threading.Lock()
        self._running = threading.Event()
        self._wake_sender = threading.Event()
        self._thread: threading.Thread | None = None
        self._consecutive_failures = 0
        self._backoff_s = retry_interval
        self._circuit_open = False

        try:
            self._database_path.parent.mkdir(parents=True, exist_ok=True)
            self._connection = sqlite3.connect(
                self._database_path,
                check_same_thread=False,
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS buffer (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at TEXT NOT NULL,
                    payload TEXT NOT NULL
                )
                """
            )
            self._connection.commit()
        except sqlite3.Error:
            logger.exception("Failed to initialize SQLite buffer")
            raise

    def start(self) -> None:
        """Start the background sender thread if it is not already running."""
        if self._running.is_set():
            return

        self._running.set()
        self._wake_sender.clear()
        self._thread = threading.Thread(
            target=self._sender_loop,
            name="data-manager-sender",
            daemon=False,
        )
        self._thread.start()
        logger.info("Sender started")

    def stop(self) -> None:
        """Request sender shutdown and wait until its thread has exited."""
        if not self._running.is_set():
            return

        self._running.clear()
        self._wake_sender.set()

        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join()

        logger.info("Sender stopped")

    def enqueue(self, packet: dict[str, Any]) -> None:
        """Serialize and persist a packet for later FIFO delivery.

        Args:
            packet: JSON-serializable gateway packet.

        Raises:
            TypeError: If packet is not a dictionary or is not JSON serializable.
            sqlite3.Error: If the packet cannot be saved to SQLite.
        """
        if not isinstance(packet, dict):
            raise TypeError("packet must be a dictionary")

        try:
            payload = json.dumps(packet, separators=(",", ":"), ensure_ascii=False)
        except (TypeError, ValueError):
            logger.exception("Failed to serialize packet for buffering")
            raise

        self._insert(payload)
        logger.info("Data buffered")
        # New packets still wake an idle sender. During network cooldown the
        # sender ignores this event so a flapping link cannot force instant retry.
        self._wake_sender.set()

    def _insert(self, payload: str) -> None:
        """Insert a serialized payload into the persistent queue.

        Args:
            payload: JSON string to persist.

        Raises:
            sqlite3.Error: If the insert operation fails.
        """
        created_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        try:
            with self._lock:
                self._connection.execute(
                    "INSERT INTO buffer (created_at, payload) VALUES (?, ?)",
                    (created_at, payload),
                )
                self._connection.commit()
        except sqlite3.Error:
            logger.exception("Failed to buffer data")
            raise

    def _get_next(self) -> tuple[int, str] | None:
        """Return the oldest queued record, or None if the queue is empty.

        Returns:
            A tuple containing the record ID and serialized payload, or None.
        """
        try:
            with self._lock:
                cursor = self._connection.execute(
                    "SELECT id, payload FROM buffer ORDER BY id ASC LIMIT 1"
                )
                row = cursor.fetchone()
        except sqlite3.Error:
            logger.exception("Failed to read buffered data")
            return None

        if row is None:
            return None
        return int(row[0]), str(row[1])

    def _delete(self, record_id: int) -> bool:
        """Delete a successfully delivered record.

        Args:
            record_id: SQLite ID of the record to remove.

        Returns:
            True when the record was deleted; otherwise False.
        """
        try:
            with self._lock:
                cursor = self._connection.execute(
                    "DELETE FROM buffer WHERE id = ?",
                    (record_id,),
                )
                self._connection.commit()
            return cursor.rowcount == 1
        except sqlite3.Error:
            logger.exception("Failed to delete delivered record %s", record_id)
            return False

    def _reset_backoff(self) -> None:
        """Return to the base retry interval after a successful delivery."""
        failures = self._consecutive_failures
        was_open = self._circuit_open
        self._consecutive_failures = 0
        self._backoff_s = self._retry_interval
        self._circuit_open = False
        if failures:
            if was_open:
                logger.info("Network recovered after %s failed attempt(s)", failures)
            else:
                logger.info("Delivery resumed after %s failed attempt(s)", failures)

    def _register_network_failure(self) -> float:
        """Increase backoff after a connectivity error and open the circuit."""
        self._consecutive_failures += 1
        if self._consecutive_failures == 1:
            self._backoff_s = self._retry_interval
        else:
            self._backoff_s = min(self._backoff_s * 2.0, self._max_backoff)

        if self._consecutive_failures >= self._circuit_threshold and not self._circuit_open:
            self._circuit_open = True
            logger.warning(
                "Network unreachable after %s attempts; pausing delivery for %.0fs",
                self._consecutive_failures,
                self._backoff_s,
            )
        return self._backoff_s

    def _wait(self, seconds: float, *, ignore_enqueue: bool = False) -> None:
        """Sleep until timeout, stop(), or (unless ignored) a new enqueue."""
        if seconds <= 0:
            return

        deadline = time.monotonic() + seconds
        while self._running.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            self._wake_sender.wait(remaining)
            if not self._running.is_set():
                return
            if ignore_enqueue:
                self._wake_sender.clear()
                continue
            self._wake_sender.clear()
            return

    def _send(self, record_id: int, payload: str) -> _DeliveryKind:
        """Send one serialized payload to the configured HTTP endpoint.

        Args:
            record_id: SQLite ID used only for logging.
            payload: JSON string stored in the persistent queue.

        Returns:
            Delivery classification used by the sender loop.
        """
        try:
            data = json.loads(payload)
            logger.info("Sending record %s", record_id)
            response = requests.post(
                self._server_url,
                json=data,
                headers=self._headers,
                timeout=self._request_timeout,
            )
        except json.JSONDecodeError:
            logger.warning("Delivery failed for record %s: invalid JSON payload", record_id)
            return _DeliveryKind.PAYLOAD
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as exc:
            logger.warning(
                "Delivery failed for record %s: %s",
                record_id,
                _summarize_network_error(exc),
            )
            return _DeliveryKind.NETWORK
        except requests.RequestException as exc:
            logger.warning("Delivery failed for record %s: %s", record_id, exc)
            return _DeliveryKind.HTTP

        if response.status_code != 200:
            logger.warning(
                "Delivery failed for record %s: HTTP %s",
                record_id,
                response.status_code,
            )
            return _DeliveryKind.HTTP
        return _DeliveryKind.OK

    def _sender_loop(self) -> None:
        """Continuously deliver the oldest queued record until stopped."""
        while self._running.is_set():
            record = self._get_next()
            if record is None:
                self._wait(self._retry_interval, ignore_enqueue=False)
                continue

            record_id, payload = record
            kind = self._send(record_id, payload)
            if kind is _DeliveryKind.OK and self._delete(record_id):
                self._reset_backoff()
                logger.info("Record delivered: %s", record_id)
                continue

            if kind is _DeliveryKind.NETWORK:
                wait_s = self._register_network_failure()
                logger.info("Retry later: record %s (wait %.0fs)", record_id, wait_s)
                self._wait(wait_s, ignore_enqueue=True)
            else:
                logger.info("Retry later: record %s", record_id)
                self._wait(self._retry_interval, ignore_enqueue=True)
