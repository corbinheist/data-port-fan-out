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
        "queue_depth": 256,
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
    def test_dest_outputs_initialization(self) -> None:
        dests = [("10.0.0.1", 8001), ("10.0.0.2", 8002)]
        f = _make_fanout(dests=dests)
        assert len(f._dest_outputs) == 2
        for i, d in enumerate(dests):
            out = f._dest_outputs[i]
            assert out.addr == d
            assert out.kind == "dest"
            assert out.sock is None  # not connected until run()

    def test_bytes_counters_start_zero(self) -> None:
        f = _make_fanout()
        assert f._bytes_in == 0
        assert f._bytes_out == 0

    def test_monitoring_counters_start_zero(self) -> None:
        f = _make_fanout()
        assert f._drops_total == 0
        assert f._overflow_drops_total == 0
        assert f._error_drops_total == 0
        assert f._slow_send_count == 0


class TestSendTimeout:
    def test_client_has_no_send_timeout(self) -> None:
        # In the writer-thread model the client socket must stay blocking (no
        # per-send timeout) so a slow send is never truncated mid-chunk; the
        # writer is unblocked by close() on overflow/shutdown instead.
        f = _make_fanout(send_timeout=2.5)
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            f._add_client(s, ("127.0.0.1", 50000))
            assert s.gettimeout() is None
        finally:
            f._drop_client(s)
            s.close()
