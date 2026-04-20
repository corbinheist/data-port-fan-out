"""Shared fixtures for tcp_fanout tests."""
from __future__ import annotations

import contextlib
import socket
import threading
import time
from collections.abc import Generator, Iterator

import pytest


@pytest.fixture
def free_port() -> Generator[int, None, None]:
    """Yield a single free TCP port on localhost."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    yield port


def get_free_port() -> int:
    """Return a free TCP port on localhost (non-fixture helper)."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextlib.contextmanager
def echo_source(
    port: int,
    data: bytes = b"hello world\n",
    repeat: int = 1,
    delay: float = 0.0,
    wait_for_connect: bool = True,
) -> Iterator[threading.Event]:
    """Context manager: TCP server that sends data to the first connected client.

    Yields an Event that is set when the client connects and data is sent.
    """
    done = threading.Event()
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", port))
    srv.listen(1)
    srv.settimeout(10.0)

    def _serve() -> None:
        try:
            conn, _ = srv.accept()
            for _ in range(repeat):
                conn.sendall(data)
                if delay > 0:
                    time.sleep(delay)
            # Keep connection open until done is set or timeout
            if wait_for_connect:
                done.wait(timeout=30)
            conn.close()
        except OSError:
            pass
        finally:
            srv.close()

    t = threading.Thread(target=_serve, daemon=True)
    t.start()
    try:
        yield done
    finally:
        done.set()
        t.join(timeout=5)


@contextlib.contextmanager
def streaming_source(
    port: int,
    chunk: bytes = b"x" * 1024,
    interval: float = 0.01,
    duration: float = 5.0,
) -> Iterator[threading.Event]:
    """Context manager: TCP server that continuously streams data chunks.

    Streams `chunk` every `interval` seconds for up to `duration` seconds.
    Yields an Event that can be set to stop early.
    """
    stop = threading.Event()
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", port))
    srv.listen(1)
    srv.settimeout(10.0)

    def _serve() -> None:
        try:
            conn, _ = srv.accept()
            conn.settimeout(1.0)
            end = time.monotonic() + duration
            while not stop.is_set() and time.monotonic() < end:
                try:
                    conn.sendall(chunk)
                except OSError:
                    break
                time.sleep(interval)
            conn.close()
        except OSError:
            pass
        finally:
            srv.close()

    t = threading.Thread(target=_serve, daemon=True)
    t.start()
    try:
        yield stop
    finally:
        stop.set()
        t.join(timeout=5)


class DataCollector:
    """Thread-safe data collector that listens on a TCP port."""

    def __init__(self, port: int, accept_timeout: float = 10.0) -> None:
        self.port = port
        self.data = bytearray()
        self._lock = threading.Lock()
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", port))
        self._srv.listen(1)
        self._srv.settimeout(accept_timeout)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            conn, _ = self._srv.accept()
            conn.settimeout(1.0)
            while not self._stop.is_set():
                try:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    with self._lock:
                        self.data.extend(chunk)
                except socket.timeout:
                    continue
            conn.close()
        except OSError:
            pass
        finally:
            self._srv.close()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)

    def received(self) -> bytes:
        with self._lock:
            return bytes(self.data)


class SlowCollector(DataCollector):
    """Like DataCollector but delays each recv to simulate backpressure."""

    def __init__(
        self, port: int, delay_per_recv: float = 0.5, accept_timeout: float = 10.0
    ) -> None:
        super().__init__(port, accept_timeout)
        self.delay_per_recv = delay_per_recv

    def _run(self) -> None:
        try:
            conn, _ = self._srv.accept()
            conn.settimeout(2.0)
            while not self._stop.is_set():
                try:
                    chunk = conn.recv(1)  # Read 1 byte at a time
                    if not chunk:
                        break
                    with self._lock:
                        self.data.extend(chunk)
                    time.sleep(self.delay_per_recv)
                except socket.timeout:
                    continue
            conn.close()
        except OSError:
            pass
        finally:
            self._srv.close()


def wait_for_port(port: int, host: str = "127.0.0.1", timeout: float = 5.0) -> None:
    """Block until a TCP port is accepting connections."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(0.5)
                s.connect((host, port))
                return
        except OSError:
            time.sleep(0.05)
    raise TimeoutError(f"Port {port} not ready after {timeout}s")


def collect_from_socket(sock: socket.socket, expected: int, timeout: float = 5.0) -> bytes:
    """Read exactly `expected` bytes from a socket, or whatever arrives before timeout."""
    sock.settimeout(timeout)
    buf = bytearray()
    deadline = time.monotonic() + timeout
    while len(buf) < expected and time.monotonic() < deadline:
        remaining = timeout - (time.monotonic() - (deadline - timeout))
        sock.settimeout(max(0.1, remaining))
        try:
            chunk = sock.recv(expected - len(buf))
            if not chunk:
                break
            buf.extend(chunk)
        except socket.timeout:
            break
    return bytes(buf)
