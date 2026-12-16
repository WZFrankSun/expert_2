from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from .service import ClientAccess


@dataclass(frozen=True)
class Settings:
    bind_host: str
    port: int
    allowed_hosts: tuple[str, ...]
    allowed_origins: tuple[str, ...]
    client_token: str = field(repr=False)
    access: ClientAccess
    sp_base_url: str
    sp_api_key: str = field(repr=False)
    db_path: Path


def _required(environ: Mapping[str, str], name: str) -> str:
    value = environ.get(name, "").strip()
    if not value:
        raise ValueError(f"{name} must be configured")
    return value


def _enabled(environ: Mapping[str, str], name: str) -> bool:
    value = environ.get(name, "false").strip().lower()
    if value not in {"true", "false"}:
        raise ValueError(f"{name} must be true or false")
    return value == "true"


def _items(environ: Mapping[str, str], name: str, default: str = "") -> tuple[str, ...]:
    return tuple(value.strip() for value in environ.get(name, default).split(",") if value.strip())


def load_settings(environ: Mapping[str, str]) -> Settings:
    host = environ.get("MCP_BIND_HOST", "127.0.0.1").strip()
    try:
        port = int(environ.get("MCP_PORT", "8012"))
    except ValueError:
        raise ValueError("MCP_PORT must be an integer between 1 and 65535") from None
    if not host or not 1 <= port <= 65535:
        raise ValueError("MCP_BIND_HOST and MCP_PORT must name a valid listener")
    listener = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
    hosts = _items(environ, "MCP_ALLOWED_HOSTS", f"{listener},localhost:{port},127.0.0.1:{port}")
    origins = _items(environ, "MCP_ALLOWED_ORIGINS", f"http://localhost:{port},http://127.0.0.1:{port}")
    if not hosts:
        raise ValueError("MCP_ALLOWED_HOSTS must name at least one host")
    token = _required(environ, "MCP_CLIENT_TOKEN")
    if not token.isascii() or any(char.isspace() or not char.isprintable() for char in token):
        raise ValueError("MCP_CLIENT_TOKEN must be a single printable ASCII token")

    sp_url = _required(environ, "SP_BASE_URL")
    url = urlsplit(sp_url)
    if url.scheme not in {"http", "https"} or not url.hostname or url.username or url.password or url.query or url.fragment:
        raise ValueError("SP_BASE_URL must be an HTTP(S) base URL without credentials, query, or fragment")
    markets = _items(environ, "MCP_ALLOWED_MARKETPLACES")
    access = ClientAccess(
        _required(environ, "MCP_CLIENT_ID"),
        _enabled(environ, "MCP_READ_ENABLED"),
        _enabled(environ, "MCP_WRITE_ENABLED"),
        frozenset(_items(environ, "MCP_ALLOWED_SHOPS")),
        frozenset("GB" if market == "UK" else market for market in markets),
    )
    db_path = environ.get("MCP_DB_PATH", ".mcp_data/pricing.sqlite3").strip()
    if not db_path:
        raise ValueError("MCP_DB_PATH must name a database file")
    return Settings(
        host, port, hosts, origins, token, access, sp_url,
        _required(environ, "SP_API_KEY"), Path(db_path),
    )
