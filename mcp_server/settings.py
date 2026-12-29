import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

from mq.settings import KafkaSettings, load_kafka
from pricing.db.pool import ConnectParams
from pricing.service import ClientAccess
from pricing.workflow import WorkflowPolicy

from .logs import LEVELS


# 刊登平台对改价接口的硬性限制：每秒最多 2 次。
MAX_POST_RPS = 2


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
    mysql: ConnectParams
    mcp_enabled: bool = True
    workflow_policy: WorkflowPolicy | None = None
    callback_url: str | None = None
    callback_token: str | None = field(default=None, repr=False)
    callback_success_code: int | None = None
    sp_get_rps: int = 5
    sp_post_rps: int = 2
    callback_retry_codes: frozenset[int] = frozenset()
    kafka: KafkaSettings | None = None
    monitoring_token: str | None = field(default=None, repr=False)
    spool_dir: Path | None = None
    volume_id: str | None = None
    registered_offsets: tuple[tuple[int, int], ...] = ()
    notice_source_id: str | None = None
    exception_callback_url: str | None = None
    exception_callback_token: str | None = field(default=None, repr=False)
    exception_success_code: int | None = None
    exception_retry_codes: frozenset[int] = frozenset()
    mysql_pool_size: int = 12
    local_dir: Path = Path(".mcp_data")
    log_level: str = "INFO"
    log_dir: Path = Path(".mcp_data/logs")


def _exception_callback(environ: Mapping[str, str], workflow: bool):
    """Real exception delivery stays off until the receiving protocol is confirmed."""
    if not _enabled(environ, "EXCEPTION_CALLBACK_ENABLED"):
        return None, None, None, frozenset()
    if not workflow:
        raise ValueError("EXCEPTION_CALLBACK_ENABLED requires WORKFLOW_ENABLED")
    url = _required(environ, "EXCEPTION_CALLBACK_URL")
    parts = urlsplit(url)
    if (parts.scheme not in {"http", "https"} or not parts.hostname or parts.username is not None
            or parts.password is not None or parts.query or parts.fragment):
        raise ValueError("EXCEPTION_CALLBACK_URL must be an HTTP(S) endpoint without credentials, query or fragment")
    token = _required(environ, "EXCEPTION_CALLBACK_TOKEN")
    if not token.isascii() or any(c.isspace() or not c.isprintable() for c in token):
        raise ValueError("Invalid EXCEPTION_CALLBACK_TOKEN")
    try:
        success = int(_required(environ, "EXCEPTION_SUCCESS_CODE"))
        retry = frozenset(map(int, _items(environ, "EXCEPTION_RETRY_CODES")))
    except ValueError as exc:
        if "must be configured" in str(exc):
            raise
        raise ValueError("Exception business codes must be integers") from None
    if success in retry:
        raise ValueError("EXCEPTION_RETRY_CODES must be distinct from EXCEPTION_SUCCESS_CODE")
    return url, token, success, retry


def _registration(environ, kafka):
    path = Path(_required(environ, "KAFKA_REGISTRATION_FILE"))
    try:
        entry = json.loads(path.read_text(encoding="utf-8"))
        offsets = entry["offsets"]
        source = kafka.source
        if (entry["source_id"], entry["topic_instance_id"], entry["topic"], entry["group_id"]) != (
            source.source_id, source.topic_instance_id, source.topic, kafka.group
        ):
            raise ValueError()
        if not isinstance(offsets, dict) or not offsets or any(
            not key.isascii() or not key.isdecimal() or str(int(key)) != key
            or type(value) is not int or value < 0 for key, value in offsets.items()
        ):
            raise ValueError()
        return tuple((int(k), v) for k, v in offsets.items())
    except (OSError, KeyError, TypeError, ValueError):
        raise ValueError("Invalid Kafka source registration") from None


def load_mysql(environ: Mapping[str, str]) -> tuple[ConnectParams, int]:
    """业务库连接配置只来自环境变量；密码不设默认值，也不会出现在 repr 中。"""
    try:
        port = int(environ.get("PRICING_MYSQL_PORT", "3306").strip() or "3306")
        size = int(environ.get("PRICING_MYSQL_POOL_SIZE", "12").strip() or "12")
    except ValueError:
        raise ValueError("PRICING_MYSQL_PORT and PRICING_MYSQL_POOL_SIZE must be integers") from None
    if not 0 < port < 65536 or not 1 <= size <= 200:
        raise ValueError("Invalid PRICING_MYSQL_PORT or PRICING_MYSQL_POOL_SIZE")
    return ConnectParams(
        _required(environ, "PRICING_MYSQL_HOST"), port, _required(environ, "PRICING_MYSQL_USER"),
        _required(environ, "PRICING_MYSQL_PASSWORD"), _required(environ, "PRICING_MYSQL_DATABASE"),
    ), size


def _required(environ: Mapping[str, str], name: str) -> str:
    value = environ.get(name, "").strip()
    if not value:
        raise ValueError(f"{name} must be configured")
    return value


def _enabled(environ: Mapping[str, str], name: str, default: str = "false") -> bool:
    value = environ.get(name, default).strip().lower()
    if value not in {"true", "false"}:
        raise ValueError(f"{name} must be true or false")
    return value == "true"


def _items(environ: Mapping[str, str], name: str, default: str = "") -> tuple[str, ...]:
    return tuple(value.strip() for value in environ.get(name, default).split(",") if value.strip())


def _number(env: Mapping[str, str], key: str, default: int) -> int:
    value = env.get(key, str(default)).strip()
    if not value.isascii() or not value.isdecimal() or int(value) < 1:
        raise ValueError(f"{key} must be a positive integer")
    return int(value)


def _post_rps(env: Mapping[str, str]) -> int:
    value = _number(env, "SP_POST_RPS", MAX_POST_RPS)
    if value > MAX_POST_RPS:
        raise ValueError(f"SP_POST_RPS 不得大于 {MAX_POST_RPS}，刊登平台限制每秒最多 {MAX_POST_RPS} 次改价")
    return value


def _policy(env: Mapping[str, str]) -> WorkflowPolicy:
    defaults = WorkflowPolicy()
    if "VERIFY_MAX_ATTEMPTS" in env:
        raise ValueError("VERIFY_MAX_ATTEMPTS 已停用，请删除，并核对 VERIFY_DELAYS（默认 5,5,10,10,10,60）"
                         "和 VERIFY_TIMEOUT_SECONDS（默认 900）")

    def delays(name: str, default: tuple[float, ...]) -> tuple[float, ...]:
        if name not in env:
            return default
        try:
            return tuple(float(value) for value in env[name].split(","))
        except ValueError:
            raise ValueError(f"{name} must contain comma-separated seconds") from None

    try:
        timeout = float(env.get("VERIFY_TIMEOUT_SECONDS", str(defaults.verification_timeout)))
    except ValueError:
        raise ValueError("Invalid VERIFY_TIMEOUT_SECONDS") from None
    try:
        reply_timeout = float(env.get("REPLY_TIMEOUT_SECONDS", str(defaults.reply_timeout)))
    except ValueError:
        raise ValueError("Invalid REPLY_TIMEOUT_SECONDS") from None
    root = env.get("WORKFLOW_STATE_DIR", "").strip()
    volume = env.get("NOTICE_VOLUME_ID", "").strip()
    if root and (not Path(root).is_absolute() or not volume):
        raise ValueError("WORKFLOW_STATE_DIR requires an absolute path and NOTICE_VOLUME_ID")
    return WorkflowPolicy(
        fault_5xx_threshold=_number(env, "FAULT_5XX_THRESHOLD", 5),
        fault_timeout_threshold=_number(env, "FAULT_TIMEOUT_THRESHOLD", 5),
        fault_recovery_successes=_number(env, "FAULT_RECOVERY_SUCCESSES", 2),
        fault_probe_interval=float(env.get("FAULT_PROBE_INTERVAL_SECONDS", "30")),
        fault_max_pause=float(env.get("FAULT_MAX_PAUSE_SECONDS", "1800")),
        state_dir=Path(root) if root else None, volume_id=volume or None,
        source_id=env.get("NOTICE_SOURCE_ID", "").strip() or env.get("KAFKA_SOURCE_ID", "").strip() or None,
        concurrency=_number(env, "WORKFLOW_CONCURRENCY", defaults.concurrency),
        get_rps=_number(env, "SP_GET_RPS", defaults.get_rps),
        post_rps=_post_rps(env),
        result_rps=_number(env, "RESULT_RPS", defaults.result_rps),
        verification_delays=delays("VERIFY_DELAYS", defaults.verification_delays),
        verification_timeout=timeout,
        reply_timeout=reply_timeout,
        submission_retry_delays=delays("PRECHECK_RETRY_DELAYS", defaults.submission_retry_delays),
        delivery_retry_delays=delays("RESULT_RETRY_DELAYS", defaults.delivery_retry_delays),
    )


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
    mcp = _enabled(environ, "MCP_ENABLED", "true")
    workflow = _enabled(environ, "WORKFLOW_ENABLED")
    callback = _enabled(environ, "RESULT_CALLBACK_ENABLED")
    kafka = load_kafka(environ)
    monitor = None
    spool = volume = None
    offsets = ()
    if kafka:
        if not workflow or not _enabled(environ, "MONITORING_ENABLED"):
            raise ValueError("Kafka requires workflow and monitoring")
        monitor = _required(environ, "MONITORING_TOKEN")
        if not monitor.isascii() or not monitor.isprintable() or any(c.isspace() for c in monitor):
            raise ValueError("Invalid monitoring token")
        if monitor == environ.get("MCP_CLIENT_TOKEN", "").strip():
            raise ValueError("Monitoring requires an independent token")
        spool = Path(_required(environ, "NOTICE_SPOOL_DIR"))
        if not spool.is_absolute():
            raise ValueError("NOTICE_SPOOL_DIR must be absolute")
        volume = _required(environ, "NOTICE_VOLUME_ID")
        offsets = _registration(environ, kafka)
    if not mcp and not workflow:
        raise ValueError("Enable MCP_ENABLED or WORKFLOW_ENABLED")
    if callback and not workflow:
        raise ValueError("RESULT_CALLBACK_ENABLED requires WORKFLOW_ENABLED")
    callback_url = _required(environ, "RESULT_CALLBACK_URL") if callback else None
    callback_token = environ.get("RESULT_CALLBACK_TOKEN", "").strip() if callback else ""
    success = environ.get("RESULT_SUCCESS_CODE", "").strip() if callback else ""
    try:
        success_code = int(success) if success else None
        retry_codes = frozenset(map(int, _items(environ, "RESULT_RETRY_CODES"))) if callback else frozenset()
    except ValueError:
        raise ValueError("Result business codes must be integers") from None
    if retry_codes and (success_code is None or success_code in retry_codes):
        raise ValueError("RESULT_RETRY_CODES requires a distinct RESULT_SUCCESS_CODE")
    if not callback_token.isascii() or any(c.isspace() or not c.isprintable() for c in callback_token):
        raise ValueError("Invalid RESULT_CALLBACK_TOKEN")
    token = _required(environ, "MCP_CLIENT_TOKEN") if mcp else ""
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
    if workflow and not (access.can_read and access.can_write and access.allowed_shops and access.allowed_marketplaces):
        raise ValueError("WORKFLOW_ENABLED requires read/write permissions and shop/marketplace allowlists")
    exception_url, exception_token, exception_success, exception_retry = _exception_callback(environ, workflow)
    notice_source = (environ.get("NOTICE_SOURCE_ID", "").strip() or environ.get("KAFKA_SOURCE_ID", "").strip()
                     or access.client_id)
    if kafka and notice_source != kafka.source.source_id:
        raise ValueError("NOTICE_SOURCE_ID must match KAFKA_SOURCE_ID so one sender serves P1 and P3")
    mysql, pool_size = load_mysql(environ)
    local_dir = Path(environ.get("PRICING_LOCAL_DIR", ".mcp_data").strip() or ".mcp_data")
    log_level = environ.get("LOG_LEVEL", "").strip().upper() or "INFO"
    if log_level not in LEVELS:
        raise ValueError(f"LOG_LEVEL must be one of {', '.join(LEVELS)}")
    log_dir = environ.get("LOG_DIR", "").strip()
    return Settings(
        host, port, hosts, origins, token, access, sp_url,
        _required(environ, "SP_API_KEY"), mysql,
        kafka=kafka, monitoring_token=monitor, spool_dir=spool, volume_id=volume,
        registered_offsets=offsets, mcp_enabled=mcp, workflow_policy=_policy(environ) if workflow else None,
        callback_url=callback_url, callback_token=callback_token or None,
        sp_get_rps=_number(environ, "SP_GET_RPS", 5), sp_post_rps=_post_rps(environ),
        callback_success_code=success_code, callback_retry_codes=retry_codes,
        notice_source_id=notice_source, exception_callback_url=exception_url,
        exception_callback_token=exception_token, exception_success_code=exception_success,
        exception_retry_codes=exception_retry, mysql_pool_size=pool_size, local_dir=local_dir,
        log_level=log_level, log_dir=Path(log_dir) if log_dir else local_dir / "logs",
    )
