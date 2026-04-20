"""Unit tests for parse_dest and CLI argument validation."""
from __future__ import annotations

import argparse
import os
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from tcp_fanout import __version__, main, parse_dest


class TestParseDest:
    def test_valid(self) -> None:
        assert parse_dest("192.168.1.1:8080") == ("192.168.1.1", 8080)

    def test_ipv6_style(self) -> None:
        # rsplit on last colon handles colon-heavy strings
        ip, port = parse_dest("::1:8080")
        assert ip == "::1"
        assert port == 8080

    def test_localhost(self) -> None:
        assert parse_dest("127.0.0.1:9999") == ("127.0.0.1", 9999)

    def test_no_colon(self) -> None:
        with pytest.raises(argparse.ArgumentTypeError, match="dest must be ip:port"):
            parse_dest("192.168.1.1")

    def test_bad_port(self) -> None:
        with pytest.raises(argparse.ArgumentTypeError, match="dest port must be int"):
            parse_dest("1.2.3.4:abc")

    def test_empty_string(self) -> None:
        with pytest.raises(argparse.ArgumentTypeError):
            parse_dest("")


class TestVersion:
    def test_version_flag(self) -> None:
        with pytest.raises(SystemExit, match="0"):
            main(["--version"])

    def test_version_string(self) -> None:
        assert isinstance(__version__, str)
        parts = __version__.split(".")
        assert len(parts) == 3
        assert all(p.isdigit() for p in parts)


class TestMainValidation:
    def test_no_outputs(self) -> None:
        result = main(["--source", "1.2.3.4", "--source-port", "80"])
        assert result == 2

    def test_listen_ip_without_port(self) -> None:
        result = main(["--source", "1.2.3.4", "--source-port", "80", "--listen-ip", "0.0.0.0"])
        assert result == 2

    def test_listen_port_without_ip(self) -> None:
        result = main(["--source", "1.2.3.4", "--source-port", "80", "--listen-port", "9000"])
        assert result == 2
