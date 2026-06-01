#!/usr/bin/env python3
"""
TCP fan-out helper.
Connects to a single source and broadcasts to:
  - local TCP listener clients (optional)
  - static destination IP:port targets (optional)

Each output (listener client or static dest) has its own bounded queue and a
dedicated writer thread. The source read loop only enqueues (it never blocks on
a consumer), so one slow consumer cannot stall the source or starve the others.

Backpressure policy is "disconnect & resync": a consumer that cannot keep up
fills its bounded queue and is then dropped cleanly (its whole connection is
closed) rather than being fed a partial/spliced chunk. Listener clients redial;
static dests reconnect on their own. A transient slowness that fits inside the
queue is absorbed and does NOT drop the consumer.
"""
from __future__ import annotations

import argparse
import contextlib
import json
import queue
import socket
import sys
import threading
import time
from dataclasses import dataclass

__version__ = "0.2.0"

Dest = tuple[str, int]

# Bound the kernel send buffer on each output socket so the explicit per-output
# queue (queue_depth chunks) is the dominant, predictable backpressure buffer,
# rather than an opaque multi-megabyte autotuned socket buffer. 64 KiB is far
# above the bandwidth-delay product on a LAN at these rates, so a consumer that
# keeps up is never throttled; a stalled consumer reaches overflow promptly.
_OUTPUT_SNDBUF = 64 * 1024


def parse_dest(value: str) -> Dest:
    if ":" not in value:
        raise argparse.ArgumentTypeError("dest must be ip:port")
    ip, port_s = value.rsplit(":", 1)
    try:
        port = int(port_s)
    except ValueError as err:
        raise argparse.ArgumentTypeError("dest port must be int") from err
    return ip, port


@dataclass
class _Output:
    """A single fan-out target: a listener client or a static dest.

    Each output owns one socket, one bounded queue, and one writer thread.
    """

    addr: tuple[str, int]
    q: queue.Queue[bytes | None]
    kind: str  # "client" | "dest"
    stop: threading.Event
    sock: socket.socket | None = None
    thread: threading.Thread | None = None
    dead: bool = False  # guarded by Fanout._lock; client removed from rotation


class Fanout:
    def __init__(
        self,
        source: tuple[str, int],
        listen: tuple[str, int] | None,
        dests: list[Dest],
        reconnect_delay: float,
        send_timeout: float,
        source_bind_ip: str | None,
        throughput_interval: float,
        label: str | None,
        log_format: str,
        color_mode: str,
        queue_depth: int = 256,
    ) -> None:
        self.source = source
        self.listen = listen
        self.dests = dests
        self.reconnect_delay = reconnect_delay
        self.send_timeout = send_timeout
        self.source_bind_ip = source_bind_ip
        self.throughput_interval = throughput_interval
        self.label = label
        self.log_format = log_format
        self.color_mode = color_mode
        self.queue_depth = max(1, queue_depth)

        self._lock = threading.Lock()
        self._stopping = threading.Event()
        self._clients: list[tuple[socket.socket, tuple[str, int]]] = []
        self._outputs: list[_Output] = []
        self._dest_outputs: list[_Output] = []
        for d in dests:
            out = _Output(
                addr=d,
                q=queue.Queue(maxsize=self.queue_depth),
                kind="dest",
                stop=self._stopping,
            )
            self._outputs.append(out)
            self._dest_outputs.append(out)

        self._bytes_in = 0
        self._bytes_out = 0
        self._drops_total = 0
        self._slow_send_count = 0
        self._overflow_drops_total = 0
        self._error_drops_total = 0
        self._client_drops_total = 0
        self._dest_drops_total = 0

    # ----- client registry -------------------------------------------------

    def _add_client(self, sock: socket.socket, addr: tuple[str, int]) -> None:
        # No send-side socket timeout: the writer blocks on sendall and is
        # unblocked by close() on overflow/shutdown. A per-send timeout would
        # truncate a chunk mid-record (corrupting a framed stream).
        with contextlib.suppress(OSError):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, _OUTPUT_SNDBUF)
        out = _Output(
            addr=addr,
            q=queue.Queue(maxsize=self.queue_depth),
            kind="client",
            stop=threading.Event(),
            sock=sock,
        )
        out.thread = threading.Thread(
            target=self._client_writer, args=(out,), daemon=True
        )
        with self._lock:
            self._clients.append((sock, addr))
            self._outputs.append(out)
        out.thread.start()

    def _drop_client(self, sock: socket.socket) -> None:
        target: _Output | None = None
        with self._lock:
            for o in self._outputs:
                if o.kind == "client" and o.sock is sock:
                    target = o
                    break
        if target is None:
            with contextlib.suppress(OSError):
                sock.close()
            return
        self._remove_client(target, reason="manual")

    def _remove_client(self, out: _Output, reason: str) -> None:
        """Idempotently drop a listener client: count, deregister, close, stop."""
        with self._lock:
            if out.dead:
                return
            out.dead = True
            self._drops_total += 1
            self._client_drops_total += 1
            if reason == "overflow":
                self._overflow_drops_total += 1
            elif reason == "error":
                self._error_drops_total += 1
            with contextlib.suppress(ValueError):
                self._outputs.remove(out)
            self._clients = [(s, a) for (s, a) in self._clients if s is not out.sock]
        out.stop.set()
        if out.sock is not None:
            with contextlib.suppress(OSError):
                out.sock.close()
        with contextlib.suppress(queue.Full):
            out.q.put_nowait(None)
        if reason == "overflow":
            print(f"[WARN] Dropping slow client {out.addr[0]}:{out.addr[1]} (buffer overflow)")
        elif reason == "error":
            print(f"[WARN] Client {out.addr[0]}:{out.addr[1]} disconnected (reset)")

    # ----- listener accept loop --------------------------------------------

    def _accept_loop(self) -> None:
        assert self.listen is not None
        host, port = self.listen
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((host, port))
        srv.listen(50)
        print(f"[INFO] Listening on {host}:{port} for clients")
        while not self._stopping.is_set():
            try:
                client, addr = srv.accept()
                print(f"[INFO] Client connected {addr[0]}:{addr[1]}")
                self._add_client(client, addr)
            except OSError:
                time.sleep(0.2)

    # ----- static dest writer ----------------------------------------------

    def _connect_dest(self, dest: Dest) -> socket.socket | None:
        ip, port = dest
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            with contextlib.suppress(OSError):
                s.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, _OUTPUT_SNDBUF)
            s.settimeout(self.send_timeout)
            s.connect((ip, port))
            print(f"[INFO] Connected to dest {ip}:{port}")
            return s
        except OSError:
            with contextlib.suppress(OSError):
                s.close()
            return None

    def _dest_writer(self, out: _Output) -> None:
        last_attempt = 0.0
        while not out.stop.is_set():
            if out.sock is None:
                now = time.monotonic()
                if now - last_attempt < self.reconnect_delay:
                    # Avoid busy-looping; keep the queue bounded while down.
                    self._drain_discard(out.q)
                    out.stop.wait(0.1)
                    continue
                last_attempt = now
                new_sock = self._connect_dest(out.addr)
                if new_sock is None:
                    self._drain_discard(out.q)
                    continue
                new_sock.settimeout(None)  # blocking writer; never truncates a chunk
                out.sock = new_sock

            try:
                item = out.q.get(timeout=0.5)
            except queue.Empty:
                continue
            if item is None:
                break
            sock = out.sock
            if sock is None:
                continue
            try:
                t0 = time.monotonic()
                sock.sendall(item)
                elapsed = time.monotonic() - t0
                with self._lock:
                    self._bytes_out += len(item)
                    if elapsed >= self.send_timeout * 0.5:
                        self._slow_send_count += 1
            except OSError:
                self._reset_dest(out, reason="error")

        if out.sock is not None:
            with contextlib.suppress(OSError):
                out.sock.close()

    def _reset_dest(self, out: _Output, reason: str) -> None:
        """Close a dest connection cleanly (so it resyncs on reconnect) and
        discard its now-unsendable buffer. The writer thread keeps running and
        reconnects after reconnect_delay."""
        sock: socket.socket | None = None
        with self._lock:
            if out.sock is not None:
                sock = out.sock
                out.sock = None
                self._drops_total += 1
                self._dest_drops_total += 1
                if reason == "overflow":
                    self._overflow_drops_total += 1
                else:
                    self._error_drops_total += 1
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.close()
            if reason == "overflow":
                print(f"[WARN] Dropping slow dest {out.addr[0]}:{out.addr[1]} (buffer overflow)")
            else:
                print(f"[WARN] Dest {out.addr[0]}:{out.addr[1]} disconnected (reset)")
        self._drain_discard(out.q)

    @staticmethod
    def _drain_discard(q: queue.Queue[bytes | None]) -> None:
        while True:
            try:
                q.get_nowait()
            except queue.Empty:
                break

    # ----- fan-out dispatch -------------------------------------------------

    def _dispatch(self, data: bytes) -> None:
        with self._lock:
            outs = list(self._outputs)
        # `data` (immutable bytes) is shared by reference across all queues.
        for out in outs:
            try:
                out.q.put_nowait(data)
            except queue.Full:
                if out.kind == "client":
                    self._remove_client(out, reason="overflow")
                else:
                    self._reset_dest(out, reason="overflow")

    def _client_writer(self, out: _Output) -> None:
        while not out.stop.is_set():
            item = out.q.get()
            if item is None:
                break
            sock = out.sock
            if sock is None:
                break
            try:
                t0 = time.monotonic()
                sock.sendall(item)
                elapsed = time.monotonic() - t0
                with self._lock:
                    self._bytes_out += len(item)
                    if elapsed >= self.send_timeout * 0.5:
                        self._slow_send_count += 1
            except OSError:
                self._remove_client(out, reason="error")
                break

    # ----- throughput reporting --------------------------------------------

    def _throughput_loop(self) -> None:
        src_ip, src_port = self.source
        label = f"{self.label} ({src_port})" if self.label else str(src_port)
        use_color = False
        if self.color_mode == "always":
            use_color = True
        elif self.color_mode == "auto":
            use_color = sys.stdout.isatty()
        last_time = time.monotonic()
        last_in = 0
        last_out = 0
        while not self._stopping.is_set():
            time.sleep(self.throughput_interval)
            now = time.monotonic()
            ts = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
            with self._lock:
                total_in = self._bytes_in
                total_out = self._bytes_out
                drops = self._drops_total
                slow_sends = self._slow_send_count
                overflow_drops = self._overflow_drops_total
                error_drops = self._error_drops_total
                client_drops = self._client_drops_total
                dest_drops = self._dest_drops_total
                client_addrs = [f"{ip}:{port}" for _, (ip, port) in self._clients]
            dt = now - last_time
            if dt <= 0:
                continue
            delta_in = total_in - last_in
            delta_out = total_out - last_out
            mbps_in = (delta_in * 8) / (dt * 1_000_000)
            mbps_out = (delta_out * 8) / (dt * 1_000_000)
            if self.log_format == "json":
                print(
                    json.dumps(
                        {
                            "type": "stat",
                            "ts": ts,
                            "label": self.label or "",
                            "port": src_port,
                            "mbps_in": round(mbps_in, 3),
                            "mbps_out": round(mbps_out, 3),
                            "clients": client_addrs,
                            "drops": drops,
                            "slow_sends": slow_sends,
                            "overflow_drops": overflow_drops,
                            "error_drops": error_drops,
                            "client_drops": client_drops,
                            "dest_drops": dest_drops,
                        }
                    )
                )
            else:
                stat_tag = "[STAT]"
                if use_color:
                    stat_tag = "\x1b[1;32m[STAT]\x1b[0m"
                clients_text = ""
                if client_addrs:
                    clients_text = f" clients={len(client_addrs)} [{', '.join(client_addrs)}]"
                else:
                    clients_text = " clients=0"
                print(
                    f"{stat_tag} {ts} {label} "
                    f"in {mbps_in:.3f} Mbps out {mbps_out:.3f} Mbps"
                    f"{clients_text}"
                    f" drops={drops} slow_sends={slow_sends}"
                    f" overflow={overflow_drops} errors={error_drops}"
                    f" client_drops={client_drops} dest_drops={dest_drops}"
                )
            last_time = now
            last_in = total_in
            last_out = total_out

    # ----- lifecycle --------------------------------------------------------

    def run(self) -> None:
        # Start one writer thread per static dest (once; survives source blips).
        for out in self._dest_outputs:
            out.thread = threading.Thread(
                target=self._dest_writer, args=(out,), daemon=True
            )
            out.thread.start()
        if self.listen is not None:
            t = threading.Thread(target=self._accept_loop, daemon=True)
            t.start()
        if self.throughput_interval > 0:
            t = threading.Thread(target=self._throughput_loop, daemon=True)
            t.start()

        src_ip, src_port = self.source
        while not self._stopping.is_set():
            print(f"[INFO] Connecting to source {src_ip}:{src_port}")
            try:
                src = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                src.settimeout(10.0)
                if self.source_bind_ip:
                    src.bind((self.source_bind_ip, 0))
                src.connect((src_ip, src_port))
                src.settimeout(None)
                print(f"[INFO] Source connected {src_ip}:{src_port}")
            except OSError:
                print("[WARN] Source connect failed, retrying...")
                time.sleep(self.reconnect_delay)
                continue

            try:
                while not self._stopping.is_set():
                    data = src.recv(4096)
                    if not data:
                        raise OSError("source closed")
                    with self._lock:
                        self._bytes_in += len(data)
                    self._dispatch(data)
            except OSError:
                with contextlib.suppress(OSError):
                    src.close()
                print("[WARN] Source disconnected, retrying...")
                time.sleep(self.reconnect_delay)

    def stop(self) -> None:
        """Signal all loops/writers to exit and close their sockets.

        Tests rely on daemon threads for teardown; this makes shutdown
        deterministic for thread-leak / reconnect tests.
        """
        self._stopping.set()
        with self._lock:
            outs = list(self._outputs)
        for out in outs:
            out.stop.set()
            with contextlib.suppress(queue.Full):
                out.q.put_nowait(None)
            if out.sock is not None:
                with contextlib.suppress(OSError):
                    out.sock.close()
        for out in outs:
            if out.thread is not None:
                out.thread.join(timeout=1.0)


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description="TCP fan-out helper")
    ap.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    ap.add_argument("--source", required=True, help="source ip")
    ap.add_argument("--source-port", type=int, required=True, help="source port")
    ap.add_argument(
        "--source-bind-ip",
        help="local bind ip for source connection (optional)",
    )
    ap.add_argument("--listen-ip", help="local listen ip (optional)")
    ap.add_argument("--listen-port", type=int, help="local listen port (optional)")
    ap.add_argument(
        "--dest",
        action="append",
        default=[],
        type=parse_dest,
        help="static destination ip:port (can repeat)",
    )
    ap.add_argument("--reconnect-delay", type=float, default=2.0)
    ap.add_argument("--send-timeout", type=float, default=1.0)
    ap.add_argument(
        "--queue-depth",
        type=int,
        default=256,
        help="max buffered chunks per output before overflow-disconnect (>=1)",
    )
    ap.add_argument(
        "--throughput-interval",
        type=float,
        default=5.0,
        help="seconds between throughput samples (0 to disable)",
    )
    ap.add_argument(
        "--label",
        help="optional label for stats (default: source port)",
    )
    ap.add_argument(
        "--log-format",
        choices=["plain", "json"],
        default="plain",
        help="throughput log format",
    )
    ap.add_argument(
        "--color",
        choices=["auto", "always", "never"],
        default="auto",
        help="colorize throughput logs (plain format only)",
    )
    args = ap.parse_args(argv)

    listen = None
    if args.listen_ip and args.listen_port:
        listen = (args.listen_ip, args.listen_port)
    elif args.listen_ip or args.listen_port:
        print("[ERROR] listen-ip and listen-port must both be set", file=sys.stderr)
        return 2

    if not listen and not args.dest:
        print("[ERROR] no outputs configured (listener or dests required)", file=sys.stderr)
        return 2

    if args.queue_depth < 1:
        print("[ERROR] queue-depth must be >= 1", file=sys.stderr)
        return 2

    fanout = Fanout(
        source=(args.source, args.source_port),
        listen=listen,
        dests=args.dest,
        reconnect_delay=args.reconnect_delay,
        send_timeout=args.send_timeout,
        source_bind_ip=args.source_bind_ip,
        throughput_interval=args.throughput_interval,
        label=args.label,
        log_format=args.log_format,
        color_mode=args.color,
        queue_depth=args.queue_depth,
    )
    fanout.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
