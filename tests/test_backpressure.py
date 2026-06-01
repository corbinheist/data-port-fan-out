"""Backpressure performance tests — slow consumer benchmarks."""
from __future__ import annotations

import os
import socket
import struct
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
        """A stuck client must not starve fast clients of throughput.

        With the per-output writer-thread model, a stuck consumer fills only its
        own queue (and is overflow-dropped); the fast clients keep tracking the
        source. The old serial fan-out throttled every output to the stuck
        client's rate, so this >=50%-of-source assertion fails there and passes here.
        """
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
                queue_depth=64,
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)

            # Stuck client: connects and never reads.
            stuck_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            stuck_sock.connect(("127.0.0.1", listen_port))

            results: list[bytes] = []

            def _fast_reader() -> None:
                data, _ = _eager_client("127.0.0.1", listen_port, duration)
                results.append(data)

            fast_threads = [threading.Thread(target=_fast_reader, daemon=True) for _ in range(2)]
            bytes_in_start = fanout._bytes_in
            for ft in fast_threads:
                ft.start()
            for ft in fast_threads:
                ft.join(timeout=duration + 5)
            streamed = fanout._bytes_in - bytes_in_start

            stuck_sock.close()

            assert streamed > 0, "Source did not advance during the window"
            for data in results:
                assert len(data) >= 0.5 * streamed, (
                    f"Fast client starved: got {len(data)} of {streamed} streamed bytes"
                )

    @pytest.mark.timeout(30)
    def test_slow_client_gets_dropped(self) -> None:
        """A client that never reads fills its queue and is overflow-dropped."""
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
                queue_depth=16,  # small so overflow fires quickly
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)

            # Connect a client that never reads. A small receive buffer bounds
            # how much the peer absorbs so the bounded queue overflows promptly
            # (independent of the host's autotuned socket buffers).
            stuck = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            stuck.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            stuck.connect(("127.0.0.1", listen_port))

            # Wait for it to be dropped (queue fills -> overflow disconnect)
            time.sleep(4.0)

            assert fanout._drops_total >= 1, "Slow client should have been dropped"
            assert fanout._overflow_drops_total >= 1, "Drop should be via overflow"

            stuck.close()

    @pytest.mark.timeout(30)
    def test_transient_slow_client_is_not_dropped(self) -> None:
        """Anti-flap guard: a brief stall that fits in the queue must NOT drop
        the consumer. The old code (1s stall > 0.5s send_timeout) dropped it."""
        src_port = get_free_port()
        listen_port = get_free_port()
        chunk = b"x" * 1024
        duration = 4.0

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
                queue_depth=256,  # ~ several seconds of slack at this rate
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)
            # The wait_for_port probe connects+closes and is itself dropped;
            # baseline past it so we measure only the transient client.
            time.sleep(0.6)
            baseline = fanout._drops_total

            # Connect, stall ~1s without reading, then drain fast to the end.
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect(("127.0.0.1", listen_port))
            time.sleep(1.0)  # transient slowness, well inside the queue
            sock.settimeout(1.0)
            end = time.monotonic() + duration
            while time.monotonic() < end:
                try:
                    if not sock.recv(65536):
                        break
                except socket.timeout:
                    continue
            sock.close()

            assert fanout._drops_total == baseline, (
                "Transient slowness within the queue must not drop the client (flap)"
            )

    @pytest.mark.timeout(15)
    def test_genuine_disconnect_dropped_immediately(self) -> None:
        """An abrupt client close is dropped via the error path, fast (well
        before the queue could overflow)."""
        src_port = get_free_port()
        listen_port = get_free_port()
        chunk = b"x" * 1024

        with streaming_source(src_port, chunk=chunk, interval=0.01, duration=10.0):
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
                queue_depth=4096,  # huge, so overflow can't be the cause
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)
            time.sleep(0.6)
            base_err = fanout._error_drops_total  # past the wait_for_port probe

            c = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            c.connect(("127.0.0.1", listen_port))
            c.recv(4096)  # read a little, then drop abruptly
            c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            c.close()  # RST

            start = time.monotonic()
            deadline = start + 5.0
            while time.monotonic() < deadline:
                if fanout._error_drops_total > base_err:
                    break
                time.sleep(0.05)
            drop_time = time.monotonic() - start

            assert fanout._error_drops_total > base_err, "Abrupt close should drop via error path"
            assert drop_time < 3.0, f"Error drop took too long: {drop_time:.1f}s"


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


class TestOverflowDrop:
    @pytest.mark.timeout(15)
    def test_overflow_triggers_drop(self) -> None:
        """A non-reading client is dropped quickly once its bounded queue fills."""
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
                queue_depth=16,
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)

            stuck = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            stuck.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            stuck.connect(("127.0.0.1", listen_port))

            start = time.monotonic()
            deadline = start + 10.0
            while time.monotonic() < deadline:
                if fanout._overflow_drops_total >= 1:
                    break
                time.sleep(0.1)

            drop_time = time.monotonic() - start
            stuck.close()

            assert fanout._drops_total >= 1, "Client was never dropped"
            assert fanout._overflow_drops_total >= 1, "Drop should be via overflow"
            assert drop_time < 8.0, f"Drop took too long: {drop_time:.1f}s"


class TestThreadHygiene:
    @pytest.mark.timeout(30)
    def test_no_thread_leak_across_reconnects(self) -> None:
        """Connecting and dropping many clients must not leak writer threads."""
        src_port = get_free_port()
        listen_port = get_free_port()
        chunk = b"x" * 1024

        with streaming_source(src_port, chunk=chunk, interval=0.01, duration=20.0):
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
                queue_depth=8,
            )
            _run_fanout_bg(fanout)
            wait_for_port(listen_port)
            time.sleep(0.5)
            baseline = threading.active_count()

            for _ in range(20):
                c = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                c.connect(("127.0.0.1", listen_port))
                time.sleep(0.05)
                c.close()  # never read -> overflow-dropped, writer must exit

            # Let writers drain/exit.
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                if threading.active_count() <= baseline + 2:
                    break
                time.sleep(0.2)

            assert threading.active_count() <= baseline + 2, (
                f"Thread leak: {threading.active_count()} vs baseline {baseline}"
            )
