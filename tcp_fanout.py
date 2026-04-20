#!/usr/bin/env python3
"""
TCP fan-out helper.
Connects to a single source and broadcasts to:
  - local TCP listener clients (optional)
  - static destination IP:port targets (optional)
"""
from __future__ import annotations

import argparse
import contextlib
import json
import socket
import sys
import threading
import time

__version__ = "0.1.0"

Dest = tuple[str, int]


def parse_dest(value: str) -> Dest:
    if ":" not in value:
        raise argparse.ArgumentTypeError("dest must be ip:port")
    ip, port_s = value.rsplit(":", 1)
    try:
        port = int(port_s)
    except ValueError as err:
        raise argparse.ArgumentTypeError("dest port must be int") from err
    return ip, port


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

        self._lock = threading.Lock()
        self._clients: list[tuple[socket.socket, tuple[str, int]]] = []
        self._dest_state: dict[Dest, tuple[socket.socket | None, float]] = {
            d: (None, 0.0) for d in dests
        }
        self._bytes_in = 0
        self._bytes_out = 0
        self._drops_total = 0
        self._send_timeouts_total = 0
        self._slow_send_count = 0

    def _add_client(self, sock: socket.socket, addr: tuple[str, int]) -> None:
        sock.settimeout(self.send_timeout)
        with self._lock:
            self._clients.append((sock, addr))

    def _drop_client(self, sock: socket.socket) -> None:
        with contextlib.suppress(OSError):
            sock.close()
        with self._lock:
            self._drops_total += 1
            for i, (client_sock, _) in enumerate(self._clients):
                if client_sock is sock:
                    self._clients.pop(i)
                    break

    def _accept_loop(self) -> None:
        assert self.listen is not None
        host, port = self.listen
        srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        srv.bind((host, port))
        srv.listen(50)
        print(f"[INFO] Listening on {host}:{port} for clients")
        while True:
            try:
                client, addr = srv.accept()
                print(f"[INFO] Client connected {addr[0]}:{addr[1]}")
                self._add_client(client, addr)
            except OSError:
                time.sleep(0.2)

    def _connect_dest(self, dest: Dest) -> socket.socket | None:
        ip, port = dest
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(self.send_timeout)
            s.connect((ip, port))
            print(f"[INFO] Connected to dest {ip}:{port}")
            return s
        except OSError:
            with contextlib.suppress(OSError):
                s.close()
            return None

    def _send_to_all(self, data: bytes) -> None:
        data_len = len(data)
        with self._lock:
            clients = list(self._clients)
            dest_items = list(self._dest_state.items())

        slow_threshold = self.send_timeout * 0.5

        # Local listener clients
        for c, _addr in clients:
            try:
                t0 = time.monotonic()
                c.sendall(data)
                elapsed = time.monotonic() - t0
                with self._lock:
                    self._bytes_out += data_len
                    if elapsed >= slow_threshold:
                        self._slow_send_count += 1
            except OSError:
                print("[WARN] Dropping local client")
                with self._lock:
                    self._send_timeouts_total += 1
                self._drop_client(c)

        # Static destination sockets
        now = time.time()
        for dest, (sock, last_attempt) in dest_items:
            if sock is None:
                if now - last_attempt < self.reconnect_delay:
                    continue
                new_sock = self._connect_dest(dest)
                with self._lock:
                    self._dest_state[dest] = (new_sock, now)
                sock = new_sock
            if sock is None:
                continue
            try:
                t0 = time.monotonic()
                sock.sendall(data)
                elapsed = time.monotonic() - t0
                with self._lock:
                    self._bytes_out += data_len
                    if elapsed >= slow_threshold:
                        self._slow_send_count += 1
            except OSError:
                print(f"[WARN] Dest {dest[0]}:{dest[1]} disconnected")
                with self._lock:
                    self._send_timeouts_total += 1
                with contextlib.suppress(OSError):
                    sock.close()
                with self._lock:
                    self._dest_state[dest] = (None, now)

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
        while True:
            time.sleep(self.throughput_interval)
            now = time.monotonic()
            ts = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
            with self._lock:
                total_in = self._bytes_in
                total_out = self._bytes_out
                drops = self._drops_total
                send_timeouts = self._send_timeouts_total
                slow_sends = self._slow_send_count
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
                            "send_timeouts": send_timeouts,
                            "slow_sends": slow_sends,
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
                )
            last_time = now
            last_in = total_in
            last_out = total_out

    def run(self) -> None:
        if self.listen is not None:
            t = threading.Thread(target=self._accept_loop, daemon=True)
            t.start()
        if self.throughput_interval > 0:
            t = threading.Thread(target=self._throughput_loop, daemon=True)
            t.start()

        src_ip, src_port = self.source
        while True:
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
                while True:
                    data = src.recv(4096)
                    if not data:
                        raise OSError("source closed")
                    with self._lock:
                        self._bytes_in += len(data)
                    self._send_to_all(data)
            except OSError:
                with contextlib.suppress(OSError):
                    src.close()
                print("[WARN] Source disconnected, retrying...")
                time.sleep(self.reconnect_delay)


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
    )
    fanout.run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
