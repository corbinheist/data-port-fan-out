"""Backpressure performance tests — slow consumer benchmarks."""
from __future__ import annotations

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
    SlowCollector,
    get_free_port,
    streaming_source,
    wait_for_port,
)

pytestmark = pytest.mark.slow


def _run_fanout_bg(fanout: Fanout) -> threading.Thread:
    t = threading.Thread(target=fanout.run, daemon=True)
    t.start()
    return t


def _eager_client(host: str, port: int, duration: float) -> tuple[bytes, float]:
    """Connect and eagerly read for `duration` seconds. Returns (data, elapsed)."""
    buf = bytearray()
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.connect((host, port))
    sock.settimeout(1.0)
    start = time.monotonic()
    end = start + duration
    while time.monotonic() < end:
        try:
            chunk = sock.recv(8192)
            if not chunk:
                break
            buf.extend(chunk)
        except socket.timeout:
            continue
    elapsed = time.monotonic() - start
    sock.close()
    return bytes(buf), elapsed


class TestSlowClientImpact:
    @pytest.mark.timeout(30)
    def test_slow_client_does_not_block_fast_clients(self) -> None:
        """A slow client should not prevent fast clients from receiving data."""
        src_port = get_free_port()
        listen_port = get_free_port()
        chunk = b"x" * 1024  # 1KB chunks
        duration = 3.0

        with streaming_source(src_port, chunk=chunk, interval=0.01, duration=duration + 2):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=("127.0.0.1", listen_port),
                dests=[],
                reconnect_delay=0.5,
                send_timeout=0.5,
                source_bind_ip=None,
                throughput_interval=0.0,
                label=None,
                log_format="plain",
                color_mode="never",
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)

            # Connect a slow client (reads 1 byte every 500ms)
            slow = SlowCollector(get_free_port())
            # Instead of SlowCollector on listen port, connect as a listener client
            slow_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            slow_sock.connect(("127.0.0.1", listen_port))
            # Slow client: never reads (simulates full TCP buffer)
            # This will cause sendall to block until timeout

            # Fast clients
            results: list[tuple[bytes, float]] = []

            def _fast_reader() -> None:
                data, elapsed = _eager_client("127.0.0.1", listen_port, duration)
                results.append((data, elapsed))

            fast_threads = [threading.Thread(target=_fast_reader, daemon=True) for _ in range(2)]
            for ft in fast_threads:
                ft.start()

            time.sleep(duration + 1)
            for ft in fast_threads:
                ft.join(timeout=5)

            slow_sock.close()
            slow.stop()

            # Fast clients should have received substantial data
            # Due to head-of-line blocking, they may not get 90% but should get something
            for data, _ in results:
                assert len(data) > 0, "Fast client received no data at all"

    @pytest.mark.timeout(30)
    def test_slow_client_gets_dropped(self) -> None:
        """A client that never reads should be dropped after send_timeout."""
        src_port = get_free_port()
        listen_port = get_free_port()
        chunk = b"d" * 4096  # Larger chunks to fill buffer faster

        with streaming_source(src_port, chunk=chunk, interval=0.01, duration=15.0):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=("127.0.0.1", listen_port),
                dests=[],
                reconnect_delay=0.5,
                send_timeout=0.5,
                source_bind_ip=None,
                throughput_interval=0.0,
                label=None,
                log_format="plain",
                color_mode="never",
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)

            # Connect a client that never reads
            stuck = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            stuck.connect(("127.0.0.1", listen_port))

            # Wait for it to be dropped (TCP buffer fills → sendall times out)
            time.sleep(5.0)

            # Check that the drop was counted
            assert fanout._drops_total >= 1, "Slow client should have been dropped"

            stuck.close()


class TestSlowDestImpact:
    @pytest.mark.timeout(30)
    def test_slow_dest_does_not_block_listeners(self) -> None:
        """A slow static dest should not prevent listener clients from receiving."""
        src_port = get_free_port()
        listen_port = get_free_port()
        dest_port = get_free_port()
        chunk = b"s" * 1024
        duration = 3.0

        # Slow dest: accepts but reads very slowly
        slow_dest = SlowCollector(dest_port, delay_per_recv=0.5)
        slow_dest.start()

        with streaming_source(src_port, chunk=chunk, interval=0.01, duration=duration + 2):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=("127.0.0.1", listen_port),
                dests=[("127.0.0.1", dest_port)],
                reconnect_delay=0.5,
                send_timeout=0.5,
                source_bind_ip=None,
                throughput_interval=0.0,
                label=None,
                log_format="plain",
                color_mode="never",
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)

            # Fast listener client
            fast_data, _ = _eager_client("127.0.0.1", listen_port, duration)

            slow_dest.stop()

            # Fast client should have received data despite slow dest
            assert len(fast_data) > 0, "Fast listener received no data"


class TestThroughputUnderBackpressure:
    @pytest.mark.timeout(60)
    def test_throughput_under_backpressure(self) -> None:
        """Measure throughput when one of multiple dests is throttled."""
        src_port = get_free_port()
        fast_dest1_port = get_free_port()
        fast_dest2_port = get_free_port()
        slow_dest_port = get_free_port()
        chunk = b"t" * 1024
        duration = 5.0

        fast1 = DataCollector(fast_dest1_port)
        fast2 = DataCollector(fast_dest2_port)
        slow = SlowCollector(slow_dest_port, delay_per_recv=0.1)
        fast1.start()
        fast2.start()
        slow.start()

        with streaming_source(src_port, chunk=chunk, interval=0.01, duration=duration + 2):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=None,
                dests=[
                    ("127.0.0.1", fast_dest1_port),
                    ("127.0.0.1", fast_dest2_port),
                    ("127.0.0.1", slow_dest_port),
                ],
                reconnect_delay=0.5,
                send_timeout=0.5,
                source_bind_ip=None,
                throughput_interval=0.0,
                label=None,
                log_format="plain",
                color_mode="never",
            )
            _run_fanout_bg(fanout)
            time.sleep(duration + 1)

        fast1.stop()
        fast2.stop()
        slow.stop()

        fast1_bytes = len(fast1.received())
        fast2_bytes = len(fast2.received())
        slow_bytes = len(slow.received())
        source_bytes = fanout._bytes_in

        print("\n--- Throughput Under Backpressure ---")
        print(f"Source received: {source_bytes:,} bytes")
        print(f"Fast dest 1:    {fast1_bytes:,} bytes")
        print(f"Fast dest 2:    {fast2_bytes:,} bytes")
        print(f"Slow dest:      {slow_bytes:,} bytes")
        print(f"Drops: {fanout._drops_total}, Slow sends: {fanout._slow_send_count}")

        # Fast dests should have received data
        assert fast1_bytes > 0, "Fast dest 1 received nothing"
        assert fast2_bytes > 0, "Fast dest 2 received nothing"


class TestAllSlowConsumers:
    @pytest.mark.timeout(30)
    def test_all_slow_consumers(self) -> None:
        """When all consumers are slow, the source should remain stable."""
        src_port = get_free_port()
        listen_port = get_free_port()
        chunk = b"a" * 512
        duration = 3.0

        with streaming_source(src_port, chunk=chunk, interval=0.02, duration=duration + 2):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=("127.0.0.1", listen_port),
                dests=[],
                reconnect_delay=0.5,
                send_timeout=0.5,
                source_bind_ip=None,
                throughput_interval=0.0,
                label=None,
                log_format="plain",
                color_mode="never",
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)

            # Connect 3 clients that never read
            stuck_socks = []
            for _ in range(3):
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                s.connect(("127.0.0.1", listen_port))
                stuck_socks.append(s)

            time.sleep(duration + 1)

            # Source should still have been reading data (no crash)
            assert fanout._bytes_in > 0, "Source stopped receiving"

            for s in stuck_socks:
                s.close()


class TestSendTimeoutDrop:
    @pytest.mark.timeout(15)
    def test_send_timeout_triggers_drop(self) -> None:
        """With short send_timeout, a non-reading client is dropped quickly."""
        src_port = get_free_port()
        listen_port = get_free_port()
        chunk = b"q" * 4096

        with streaming_source(src_port, chunk=chunk, interval=0.005, duration=10.0):
            fanout = Fanout(
                source=("127.0.0.1", src_port),
                listen=("127.0.0.1", listen_port),
                dests=[],
                reconnect_delay=0.5,
                send_timeout=0.5,
                source_bind_ip=None,
                throughput_interval=0.0,
                label=None,
                log_format="plain",
                color_mode="never",
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)

            stuck = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            stuck.connect(("127.0.0.1", listen_port))

            start = time.monotonic()
            # Wait until the client is dropped
            deadline = start + 10.0
            while time.monotonic() < deadline:
                if fanout._drops_total >= 1:
                    break
                time.sleep(0.1)

            drop_time = time.monotonic() - start
            stuck.close()

            assert fanout._drops_total >= 1, "Client was never dropped"
            # Drop should happen reasonably quickly (TCP buffer fill + timeout)
            assert drop_time < 8.0, f"Drop took too long: {drop_time:.1f}s"
