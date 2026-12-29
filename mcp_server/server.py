import asyncio
import logging
from contextlib import asynccontextmanager
from hmac import compare_digest

from anyio import CancelScope, create_task_group
from mcp import types
from mcp.server import Server
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from mcp.server.transport_security import TransportSecuritySettings
from mcp.shared.exceptions import McpError
from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import Headers
from starlette.responses import JSONResponse
from starlette.routing import Route
from starlette.types import Receive, Scope, Send

from db import migrate
from integrations.exception_http import ExceptionHttpClient, json_acknowledgement
from integrations.result_http import ResultHttpClient
from integrations.sp_http import SpHttpClient
from pricing.db.instance_lock import InstanceLock, LockNotAcquired
from pricing.db.pool import make_pool, open_connection
from pricing.durable import DurableFiles, StateDirError
from pricing.fault_store import LOCAL_VOLUME, FaultStore, local_journal
from pricing.notice_delivery import NoticeWorker
from pricing.notice_spool import damaged
from pricing.notice_store import NoticeStore
from pricing.notices import NoticeEvent, NoticeIngress
from pricing.rate_limit import RateLimits
from mq.consumer import KafkaRuntime
from pricing.service import PricingService
from pricing.store import ExecutionStore
from pricing.workflow import PricingWorkflow

from .settings import Settings
from .tools import call_pricing_tool, tool_definitions


_LOG = logging.getLogger(__name__)


def _notice_spools(settings: Settings, service: PricingService) -> list[tuple[object, str]]:
    """P1 fault-journal volume and the P3 spool directory, without duplicates."""
    spools = []
    policy = settings.workflow_policy
    if policy is not None:
        if policy.state_dir is not None:
            spools.append((policy.state_dir, policy.volume_id))
        else:
            local = local_journal(service.store.local_dir)
            if local.exists():
                spools.append((local, LOCAL_VOLUME))
    if settings.spool_dir is not None and settings.volume_id is not None:
        spools.append((settings.spool_dir, settings.volume_id))
    unique = []
    for root, volume in spools:
        if all(root != seen for seen, _ in unique):
            unique.append((root, volume))
    return unique


def _reconcile_notices(settings: Settings, service: PricingService) -> int:
    """Run once by the lock owner before any worker starts. A failure never blocks startup."""
    store = NoticeStore(service.store.pool)
    count = 0
    for root, volume in _notice_spools(settings, service):
        try:
            count += NoticeIngress(store, root, volume).reconcile(settings.notice_source_id)
        except Exception as exc:
            _LOG.error("Notice spool reconcile failed error=%s", type(exc).__name__)
    return count


class _McpEndpoint:
    def __init__(self, sessions: StreamableHTTPSessionManager, token: str):
        self._sessions = sessions
        self._token = token.encode("ascii")

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        auth = Headers(scope=scope).getlist("authorization")
        scheme, _, credential = auth[0].partition(" ") if len(auth) == 1 else ("", "", "")
        if scheme.lower() != "bearer" or not compare_digest(credential.encode("latin-1"), self._token):
            response = JSONResponse(
                {"error": "unauthorized"}, 401, headers={"WWW-Authenticate": "Bearer"},
            )
            await response(scope, receive, send)
            return
        await self._sessions.handle_request(scope, receive, send)


def _verify_state(settings: Settings, service: PricingService) -> None:
    """启动前校验故障日志与通知暂存目录。任何问题都拒绝启动：丢失历史会让暂停状态和待补通知静默归零。"""
    policy = settings.workflow_policy
    directories = {}
    if policy is not None:
        label = "WORKFLOW_STATE_DIR"
        if policy.state_dir is None:
            label = "PRICING_LOCAL_DIR"
            _LOG.warning("WORKFLOW_STATE_DIR is not set; fault journal stays under PRICING_LOCAL_DIR (local trial only)")
            root, volume = local_journal(service.store.local_dir), None
        else:
            root, volume = policy.state_dir, policy.volume_id
            directories[label] = DurableFiles(root, volume)
            directories[label].ready(label)
        if FaultStore(root, policy.source_id or settings.access.client_id, volume).unsafe:
            raise StateDirError(f"{label} 故障日志损坏或不可读：{root}")
    if settings.spool_dir is not None:
        directories["NOTICE_SPOOL_DIR"] = DurableFiles(settings.spool_dir, settings.volume_id)
        directories["NOTICE_SPOOL_DIR"].ready("NOTICE_SPOOL_DIR")
    for label, files in directories.items():
        if names := damaged(files):
            raise StateDirError(f"{label} 有 {len(names)} 个暂存通知损坏：{files.root}（{names[0]}）")


def _verify_schema(settings: Settings) -> None:
    """启动只核对表结构版本，不建表；不一致时抛 SchemaVersionError 拒绝启动。"""
    conn = open_connection(settings.mysql)
    try:
        migrate.verify(conn)
    finally:
        conn.close()


def build_app(
    settings: Settings, service: PricingService | None = None, *, workflow: PricingWorkflow | None = None,
    kafka_runtime: KafkaRuntime | None = None,
) -> Starlette:
    if workflow is not None:
        if service is not None and service is not workflow.service:
            raise ValueError("The MCP tools and workflow must share the same PricingService")
        service = workflow.service
    owned_pool = None
    if service is None:
        owned_pool = make_pool(settings.mysql, settings.mysql_pool_size)
        service = PricingService(
            SpHttpClient(settings.sp_base_url, settings.sp_api_key),
            ExecutionStore(owned_pool, settings.local_dir),
        )
    if workflow is None and settings.workflow_policy is None:
        service.limits = RateLimits(settings.sp_get_rps, settings.sp_post_rps)
    if workflow is None and settings.workflow_policy is not None:
        client = ResultHttpClient(
            settings.callback_url, token=settings.callback_token,
            success_code=settings.callback_success_code, retry_codes=settings.callback_retry_codes,
        ) if settings.callback_url else None
        workflow = PricingWorkflow(service, settings.access, client, policy=settings.workflow_policy)
    if settings.kafka is not None:
        if workflow is None or workflow.access != settings.access or not settings.monitoring_token:
            raise ValueError("Kafka requires the authorized shared workflow and monitoring")
        if kafka_runtime is None:
            kafka_runtime = KafkaRuntime(settings)
        if kafka_runtime.settings != settings:
            raise ValueError("Kafka runtime configuration mismatch")
        kafka_runtime.bind(workflow)
    elif kafka_runtime is not None:
        raise ValueError("Kafka runtime requires KAFKA_ENABLED")
    # The only exception sender in the process. P1 system and P3 message notices share it.
    notice_store = NoticeStore(service.store.pool)
    notice_worker = None
    if settings.exception_callback_url is not None:
        if workflow is None:
            raise ValueError("Exception delivery requires the shared workflow")
        notice_worker = NoticeWorker(notice_store, settings.notice_source_id, ExceptionHttpClient(
            settings.exception_callback_url, token=settings.exception_callback_token,
            acknowledge=json_acknowledgement(settings.exception_success_code, settings.exception_retry_codes),
        ))
    if kafka_runtime is not None:
        if notice_worker is not None and kafka_runtime.sender is not None:
            raise ValueError("Only one exception sender per process")
        if kafka_runtime.notices is None:
            # P3 enqueues through the same P1 store; no Kafka-local notice storage or sender.
            kafka_runtime.notices = (NoticeIngress(notice_store, settings.spool_dir, settings.volume_id), NoticeEvent)
    mcp = Server("amazon-clearance-pricing")

    @mcp.list_tools()
    async def list_tools() -> list[types.Tool]:
        return tool_definitions()

    async def call_tool(request: types.CallToolRequest) -> types.ServerResult:
        try:
            result = await run_in_threadpool(call_pricing_tool, service, settings.access, request.params.name,
                                             request.params.arguments or {}, workflow)
        except Exception:
            # 异常已在 call_pricing_tool 中记录。不能确定是否写入时不返回业务结果，由调用方沿用原编号重试。
            raise McpError(types.ErrorData(
                code=types.INTERNAL_ERROR, message="处理结果不确定，请沿用原请求编号和原参数重试")) from None
        return types.ServerResult(result)

    # 不用 SDK 的 call_tool 装饰器：它会把未处理异常变成 isError=true，调用方会误认为请求已被明确拒绝。
    mcp.request_handlers[types.CallToolRequest] = call_tool

    sessions = StreamableHTTPSessionManager(
        app=mcp,
        json_response=True,
        stateless=True,
        security_settings=TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=list(settings.allowed_hosts),
            allowed_origins=list(settings.allowed_origins),
        ),
    )

    @asynccontextmanager
    async def lifespan(_: Starlette):
        loop = asyncio.get_running_loop()
        scope_holder = []

        def on_lost():
            # 失去单活实例锁：先关闭业务连接池（之后任何持久化都会失败，不会再发起新的改价），再停止后台工作者。
            _LOG.critical("Instance lock lost; stopping pricing workers and closing the database pool")
            service.store.pool.close()
            for scope in scope_holder:
                loop.call_soon_threadsafe(scope.cancel)
            # 工作者停止后进程已无用处：通知入口退出，由外部守护重启并重新取锁。
            app.state.instance_lost = True
            app.state.request_exit()

        instance = InstanceLock(settings.mysql, "serving", on_lost=on_lost)
        try:
            await run_in_threadpool(instance.acquire)
        except LockNotAcquired:
            _LOG.critical("Another pricing service instance holds the database lock; refusing to start")
            raise
        try:
            await run_in_threadpool(_verify_schema, settings)
            await run_in_threadpool(_verify_state, settings, service)
            service.store.recover_on_start()
            if workflow is not None:
                await run_in_threadpool(_reconcile_notices, settings, service)
            async with sessions.run(), create_task_group() as workers:
                scope_holder.append(workers.cancel_scope)
                if workflow is not None:
                    workers.start_soon(workflow.run)
                if notice_worker is not None:
                    workers.start_soon(notice_worker.run)
                if kafka_runtime is not None:
                    workers.start_soon(kafka_runtime.run)
                try:
                    yield
                finally:
                    with CancelScope(shield=True):
                        if kafka_runtime is not None:
                            await kafka_runtime.drain()
                    workers.cancel_scope.cancel()
        finally:
            # 先停工作者再释放锁；正常退出不触发 on_lost。
            await run_in_threadpool(instance.release)
            if owned_pool is not None:
                owned_pool.close()

    routes = [Route("/mcp", _McpEndpoint(sessions, settings.client_token))] if settings.mcp_enabled else []
    if kafka_runtime is not None:
        from .monitoring import monitoring_routes

        routes.extend(monitoring_routes(kafka_runtime.health, settings.monitoring_token))
    app = Starlette(routes=routes, lifespan=lifespan)
    app.state.workflow = workflow
    app.state.instance_lost = False
    app.state.request_exit = lambda: None  # 由进程入口替换为“停止 HTTP 服务”
    app.state.notice_worker = notice_worker
    app.router.redirect_slashes = False
    return app
