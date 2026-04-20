"""Unit tests for Fanout class internals."""
from __future__ import annotations

import os
import socket
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tcp_fanout import Fanout


def _make_fanout(**kwargs: object) -> Fanout:
    """Create a Fanout instance with sensible defaults for testing."""
    defaults = {
        "source": ("127.0.0.1", 9999),
        "listen": None,
        "dests": [],
        "reconnect_delay": 1.0,
        "send_timeout": 1.0,
        "source_bind_ip": None,
        "throughput_interval": 0.0,
        "label": None,
        "log_format": "plain",
        "color_mode": "never",
    }
    defaults.update(kwargs)
    return Fanout(**defaults)  # type: ignore[arg-type]


class TestClientManagement:
    def test_add_and_drop_client(self) -> None:
        f = _make_fanout()
        s1 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s2 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            f._add_client(s1, ("127.0.0.1", 50000))
            f._add_client(s2, ("127.0.0.1", 50001))
            assert len(f._clients) == 2

            f._drop_client(s1)
            assert len(f._clients) == 1
            assert f._clients[0][0] is s2
        finally:
            s1.close()
            s2.close()

    def test_drop_nonexistent_client(self) -> None:
        f = _make_fanout()
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            # Should not crash when dropping unknown socket
            f._drop_client(s)
            assert len(f._clients) == 0
        finally:
            s.close()

    def test_drop_increments_counter(self) -> None:
        f = _make_fanout()
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            f._add_client(s, ("127.0.0.1", 50000))
            assert f._drops_total == 0
            f._drop_client(s)
            assert f._drops_total == 1
        finally:
            pass  # already closed by _drop_client


class TestStateInitialization:
    def test_dest_state_initialization(self) -> None:
        dests = [("10.0.0.1", 8001), ("10.0.0.2", 8002)]
        f = _make_fanout(dests=dests)
        for d in dests:
            sock, last_attempt = f._dest_state[d]
            assert sock is None
            assert last_attempt == 0.0

    def test_bytes_counters_start_zero(self) -> None:
        f = _make_fanout()
        assert f._bytes_in == 0
        assert f._bytes_out == 0

    def test_monitoring_counters_start_zero(self) -> None:
        f = _make_fanout()
        assert f._drops_total == 0
        assert f._send_timeouts_total == 0
        assert f._slow_send_count == 0


class TestSendTimeout:
    def test_send_timeout_applied_to_client(self) -> None:
        f = _make_fanout(send_timeout=2.5)
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            f._add_client(s, ("127.0.0.1", 50000))
            assert s.gettimeout() == 2.5
        finally:
            s.close()
