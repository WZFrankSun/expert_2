from contextlib import asynccontextmanager
from hmac import compare_digest

from anyio import create_task_group
from mcp import types
from mcp.server import Server
from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
from mcp.server.transport_security import TransportSecuritySettings
from starlette.applications import Starlette
from starlette.concurrency import run_in_threadpool
from starlette.datastructures import Headers
from starlette.responses import JSONResponse
from starlette.routing import Route
from starlette.types import Receive, Scope, Send

from integrations.result_http import ResultHttpClient
from integrations.sp_http import SpHttpClient
from pricing.rate_limit import RateLimits
from pricing.service import PricingService
from pricing.store import ExecutionStore
from pricing.workflow import PricingWorkflow

from .settings import Settings
from .tools import call_pricing_tool, tool_definitions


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


def build_app(
    settings: Settings, service: PricingService | None = None, *, workflow: PricingWorkflow | None = None,
) -> Starlette:
    if workflow is not None:
        if service is not None and service is not workflow.service:
            raise ValueError("The MCP tools and workflow must share the same PricingService")
        service = workflow.service
    if service is None:
        service = PricingService(
            SpHttpClient(settings.sp_base_url, settings.sp_api_key),
            ExecutionStore(settings.db_path),
        )
    if workflow is None and settings.workflow_policy is None:
        service.limits = RateLimits(settings.sp_get_rps, settings.sp_post_rps)
    if workflow is None and settings.workflow_policy is not None:
        client = ResultHttpClient(
            settings.callback_url, token=settings.callback_token,
            success_code=settings.callback_success_code, retry_codes=settings.callback_retry_codes,
        ) if settings.callback_url else None
        workflow = PricingWorkflow(service, settings.access, client, policy=settings.workflow_policy)
    mcp = Server("amazon-clearance-pricing")

    @mcp.list_tools()
    async def list_tools() -> list[types.Tool]:
        return tool_definitions()

    @mcp.call_tool(validate_input=False)
    async def call_tool(name: str, arguments: dict[str, object]) -> types.CallToolResult:
        return await run_in_threadpool(call_pricing_tool, service, settings.access, name, arguments)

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
        with service.store.serving():
            service.store.recover_on_start()
            async with sessions.run(), create_task_group() as workers:
                if workflow is not None:
                    workers.start_soon(workflow.run)
                try:
                    yield
                finally:
                    workers.cancel_scope.cancel()

    routes = [Route("/mcp", _McpEndpoint(sessions, settings.client_token))] if settings.mcp_enabled else []
    app = Starlette(routes=routes, lifespan=lifespan)
    app.router.redirect_slashes = False
    return app
