"""Integration tests: real sockets, full pipeline."""
from __future__ import annotations

import json
import os
import socket
import sys
import threading
import time

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tcp_fanout import Fanout
from tests.conftest import (
    DataCollector,
    collect_from_socket,
    get_free_port,
    streaming_source,
    wait_for_port,
)


def _run_fanout_bg(fanout: Fanout) -> threading.Thread:
    """Start fanout.run() in a daemon thread."""
    t = threading.Thread(target=fanout.run, daemon=True)
    t.start()
    return t


class TestSourceToListener:
    def test_source_to_single_listener_client(self) -> None:
        src_port = get_free_port()
        listen_port = get_free_port()
        chunk = b"test data 12345\n"

        with streaming_source(src_port, chunk=chunk, interval=0.05, duration=5.0):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=("127.0.0.1", listen_port),
                dests=[],
                reconnect_delay=0.5,
                send_timeout=1.0,
                source_bind_ip=None,
                throughput_interval=0.0,
                label=None,
                log_format="plain",
                color_mode="never",
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)

            client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            client.connect(("127.0.0.1", listen_port))
            received = collect_from_socket(client, len(chunk), timeout=5.0)
            client.close()

            assert len(received) >= len(chunk)

    def test_source_to_multiple_clients(self) -> None:
        src_port = get_free_port()
        listen_port = get_free_port()
        chunk = b"broadcast data\n"

        with streaming_source(src_port, chunk=chunk, interval=0.05, duration=5.0):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=("127.0.0.1", listen_port),
                dests=[],
                reconnect_delay=0.5,
                send_timeout=1.0,
                source_bind_ip=None,
                throughput_interval=0.0,
                label=None,
                log_format="plain",
                color_mode="never",
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)

            clients = []
            for _ in range(2):
                c = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                c.connect(("127.0.0.1", listen_port))
                clients.append(c)

            time.sleep(1.0)

            for c in clients:
                received = collect_from_socket(c, len(chunk), timeout=3.0)
                assert len(received) > 0, "Client received no data"
                c.close()


class TestSourceToStaticDest:
    def test_source_to_static_dest(self) -> None:
        src_port = get_free_port()
        dest_port = get_free_port()
        chunk = b"dest data chunk\n"

        collector = DataCollector(dest_port)
        collector.start()

        with streaming_source(src_port, chunk=chunk, interval=0.05, duration=5.0):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=None,
                dests=[("127.0.0.1", dest_port)],
                reconnect_delay=0.5,
                send_timeout=1.0,
                source_bind_ip=None,
                throughput_interval=0.0,
                label=None,
                log_format="plain",
                color_mode="never",
            )
            _run_fanout_bg(fanout)

            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if len(collector.received()) >= len(chunk):
                    break
                time.sleep(0.1)

            collector.stop()
            assert len(collector.received()) > 0, "Static dest received no data"

    def test_source_to_mixed_outputs(self) -> None:
        src_port = get_free_port()
        listen_port = get_free_port()
        dest_port = get_free_port()
        chunk = b"mixed output data\n"

        collector = DataCollector(dest_port)
        collector.start()

        with streaming_source(src_port, chunk=chunk, interval=0.05, duration=5.0):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=("127.0.0.1", listen_port),
                dests=[("127.0.0.1", dest_port)],
                reconnect_delay=0.5,
                send_timeout=1.0,
                source_bind_ip=None,
                throughput_interval=0.0,
                label=None,
                log_format="plain",
                color_mode="never",
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)

            client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            client.connect(("127.0.0.1", listen_port))

            time.sleep(1.0)

            client_data = collect_from_socket(client, len(chunk), timeout=3.0)
            client.close()

            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if len(collector.received()) >= len(chunk):
                    break
                time.sleep(0.1)
            collector.stop()

            assert len(client_data) > 0, "Listener client received no data"
            assert len(collector.received()) > 0, "Static dest received no data"


class TestDisconnectResilience:
    def test_client_disconnect_no_crash(self) -> None:
        src_port = get_free_port()
        listen_port = get_free_port()
        chunk = b"x" * 100

        with streaming_source(src_port, chunk=chunk, interval=0.05, duration=5.0):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=("127.0.0.1", listen_port),
                dests=[],
                reconnect_delay=0.5,
                send_timeout=1.0,
                source_bind_ip=None,
                throughput_interval=0.0,
                label=None,
                log_format="plain",
                color_mode="never",
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)

            # Connect two clients
            c1 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            c1.connect(("127.0.0.1", listen_port))
            c2 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            c2.connect(("127.0.0.1", listen_port))

            time.sleep(0.5)

            # Disconnect c1 abruptly
            c1.close()

            # c2 should still receive data
            time.sleep(1.0)
            received = collect_from_socket(c2, 100, timeout=3.0)
            c2.close()

            assert len(received) > 0

    def test_dest_reconnect(self) -> None:
        src_port = get_free_port()
        dest_port = get_free_port()
        chunk = b"y" * 50

        # First collector — will disconnect after receiving some data
        collector1 = DataCollector(dest_port)
        collector1.start()

        with streaming_source(src_port, chunk=chunk, interval=0.05, duration=10.0):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=None,
                dests=[("127.0.0.1", dest_port)],
                reconnect_delay=0.5,
                send_timeout=1.0,
                source_bind_ip=None,
                throughput_interval=0.0,
                label=None,
                log_format="plain",
                color_mode="never",
            )
            _run_fanout_bg(fanout)

            # Let it receive some data then stop
            time.sleep(1.0)
            collector1.stop()
            first_data = collector1.received()
            assert len(first_data) > 0

            # Start a new collector on the same port
            time.sleep(0.3)
            collector2 = DataCollector(dest_port)
            collector2.start()

            # Wait for reconnect + new data
            time.sleep(2.0)
            collector2.stop()
            second_data = collector2.received()
            assert len(second_data) > 0


class TestSourceReconnect:
    def test_source_reconnect(self) -> None:
        """Verify fanout reconnects when source drops and new source appears."""
        src_port = get_free_port()
        dest_port = get_free_port()
        chunk = b"session1\n"

        # First source session — use a dest (no listener race)
        collector1 = DataCollector(dest_port)
        collector1.start()

        with streaming_source(src_port, chunk=chunk, interval=0.05, duration=2.0):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=None,
                dests=[("127.0.0.1", dest_port)],
                reconnect_delay=0.5,
                send_timeout=1.0,
                source_bind_ip=None,
                throughput_interval=0.0,
                label=None,
                log_format="plain",
                color_mode="never",
            )
            _run_fanout_bg(fanout)
            time.sleep(1.5)

        collector1.stop()
        first_bytes = fanout._bytes_in
        assert first_bytes > 0, "No data received from first source session"

        # Source is down; fanout should be retrying.
        # Start second source session
        time.sleep(1.0)
        with streaming_source(src_port, chunk=b"session2\n", interval=0.05, duration=3.0):
            time.sleep(2.0)

        second_bytes = fanout._bytes_in
        assert second_bytes > first_bytes, "No new data after source reconnect"


class TestThroughputStats:
    def test_throughput_stats_emitted(self, capsys: pytest.CaptureFixture[str]) -> None:
        src_port = get_free_port()
        listen_port = get_free_port()

        with streaming_source(src_port, chunk=b"z" * 100, interval=0.05, duration=5.0):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=("127.0.0.1", listen_port),
                dests=[],
                reconnect_delay=0.5,
                send_timeout=1.0,
                source_bind_ip=None,
                throughput_interval=1.0,
                label="test",
                log_format="plain",
                color_mode="never",
            )
            _run_fanout_bg(fanout)

            # Wait for at least one stat line
            time.sleep(2.5)

        captured = capsys.readouterr()
        assert "[STAT]" in captured.out
        assert "drops=" in captured.out
        assert "slow_sends=" in captured.out

    def test_throughput_json_format(self, capsys: pytest.CaptureFixture[str]) -> None:
        src_port = get_free_port()
        listen_port = get_free_port()

        with streaming_source(src_port, chunk=b"j" * 100, interval=0.05, duration=5.0):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=("127.0.0.1", listen_port),
                dests=[],
                reconnect_delay=0.5,
                send_timeout=1.0,
                source_bind_ip=None,
                throughput_interval=1.0,
                label="jsontest",
                log_format="json",
                color_mode="never",
            )
            _run_fanout_bg(fanout)

            time.sleep(2.5)

        captured = capsys.readouterr()
        # Find JSON stat lines
        stat_lines = [
            line for line in captured.out.splitlines()
            if line.startswith("{") and '"type"' in line
        ]
        assert len(stat_lines) >= 1

        obj = json.loads(stat_lines[0])
        assert obj["type"] == "stat"
        assert "mbps_in" in obj
        assert "mbps_out" in obj
        assert "drops" in obj
        assert "slow_sends" in obj
        assert "overflow_drops" in obj
        assert "error_drops" in obj
        assert "clients" in obj
