import ipaddress
import socket
from typing import Any


def resolve_ipv4_hostaddr(host: str | None, port: int = 5432) -> str | None:
    """Resolve an IPv4 address for a hostname so libpq avoids unreachable IPv6 routes."""
    if not host or host.startswith("/"):
        return None
    try:
        ipaddress.ip_address(host)
        return None
    except ValueError:
        pass
    try:
        infos = socket.getaddrinfo(host, port, socket.AF_INET, socket.SOCK_STREAM)
    except OSError:
        return None
    return infos[0][4][0] if infos else None


def build_conn_args(conn: Any, default_connect_timeout: int = 15) -> dict[str, Any]:
    """Build libpq/psycopg keyword args from an Airflow Connection, pinning IPv4 when available."""
    port = int(conn.port or 5432)
    conn_args: dict[str, Any] = {
        "host": conn.host,
        "user": conn.login,
        "password": conn.password,
        "dbname": conn.schema,
        "port": port,
    }
    for arg_name, arg_val in (conn.extra_dejson or {}).items():
        conn_args[arg_name] = arg_val

    conn_args.setdefault("connect_timeout", default_connect_timeout)
    if "hostaddr" not in conn_args:
        hostaddr = resolve_ipv4_hostaddr(conn.host, port)
        if hostaddr:
            # Keep host intact for TLS SNI/certificate verification while forcing IPv4 TCP routing.
            conn_args["hostaddr"] = hostaddr
    return conn_args


def get_warehouse_conn(conn_id: str, connect_timeout: int = 15):
    """Open a Postgres connection via Airflow's PostgresHook with IPv4 hostaddr resolution."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    hook = PostgresHook(postgres_conn_id=conn_id)
    conn = hook.get_connection(conn_id)
    conn_args = build_conn_args(conn, default_connect_timeout=connect_timeout)
    for ignored in getattr(hook, "ignored_extra_options", ()):
        conn_args.pop(ignored, None)
    hook.conn = hook._create_connection(conn_args)
    return hook.conn
