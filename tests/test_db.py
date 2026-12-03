import socket
from types import SimpleNamespace

from aq import db


def test_resolve_ipv4_hostaddr_skips_ip_literals_and_sockets():
    assert db.resolve_ipv4_hostaddr(None) is None
    assert db.resolve_ipv4_hostaddr("/var/run/postgresql") is None
    assert db.resolve_ipv4_hostaddr("127.0.0.1") is None
    assert db.resolve_ipv4_hostaddr("::1") is None


def test_build_conn_args_pins_ipv4_and_preserves_host(monkeypatch):
    def fake_getaddrinfo(host, port, family, socktype):
        assert host == "ep-example.aws.neon.tech"
        assert port == 5432
        assert family == socket.AF_INET
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("18.136.225.198", 5432))]

    monkeypatch.setattr(db.socket, "getaddrinfo", fake_getaddrinfo)
    conn = SimpleNamespace(
        host="ep-example.aws.neon.tech",
        login="neondb_owner",
        password="secret",
        schema="neondb",
        port=5432,
        extra_dejson={"sslmode": "require"},
    )

    args = db.build_conn_args(conn)
    assert args["host"] == "ep-example.aws.neon.tech"
    assert args["hostaddr"] == "18.136.225.198"
    assert args["sslmode"] == "require"
    assert args["connect_timeout"] == 15
