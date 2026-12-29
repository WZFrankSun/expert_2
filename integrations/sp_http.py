import json
from contextlib import contextmanager
from copy import copy
from threading import Lock
from functools import lru_cache
from decimal import Decimal, DecimalException
from time import time
from urllib.parse import quote

import anyio
import httpx
import requests

from .retry_after import retry_after
from pricing.contract import Target, normalize_issues, safe_text


# Longest wait a listing-service Retry-After may impose on GET or POST (seconds).
RETRY_AFTER_CAP = 60.0


@lru_cache(maxsize=1)
def _verification_tls():
    return httpx.create_ssl_context()


class SubmissionResponse(dict):
    """Transport timestamp kept out of the public JSON payload."""

    def __init__(self, data, received_at: float):
        super().__init__(data)
        self.received_at = received_at


class UpstreamError(Exception):
    def __init__(
        self,
        message: str,
        *,
        http_status: int | None = None,
        server_code: int | str | None = None,
        data: dict[str, object] | None = None,
        known_not_submitted: bool = False,
        detected_at: float | None = None,
        timed_out: bool = False,
        retry_at: float | None = None,
        server_msg: str | None = None,
    ):
        super().__init__(message)
        self.http_status = http_status
        self.server_code = server_code
        self.server_msg = server_msg  # 已脱敏，只用于分类和内部排查
        self.data = data
        self.known_not_submitted = known_not_submitted
        self.detected_at = detected_at
        self.retry_at = retry_at
        self.timed_out = timed_out


class SpHttpClient:
    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        session: requests.Session | None = None,
        get_timeout: tuple[float, float] = (2.0, 5.0),
        post_timeout: tuple[float, float] = (2.0, 8.0),
    ):
        self.base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._session = session
        self._session_lock = Lock()
        self._start = lambda: None
        self._get_timeout = get_timeout
        self._post_timeout = post_timeout

    def with_start(self, start):
        # Only the lightweight call wrapper is copied. Never mutate the shared client.
        client = copy(self)
        client._start = start
        return client

    @contextmanager
    def _connection(self):
        if self._session is None:
            with requests.Session() as session:
                yield session
        else:
            # Injected sessions are single-owner. Production calls open distinct sessions.
            with self._session_lock:
                yield self._session

    async def _bounded_get(self, url, params, headers, budget):
        # One cancellation scope covers connect, headers and the entire body, including slow chunks.
        with anyio.fail_after(budget):
            async with httpx.AsyncClient(follow_redirects=False, verify=_verification_tls()) as client:
                left = anyio.current_effective_deadline() - anyio.current_time()
                if left <= 0:
                    raise TimeoutError
                timeout = httpx.Timeout(left, connect=min(left, self._get_timeout[0]))
                self._start()
                return await client.get(url, params=params, headers=headers, timeout=timeout)

    # 固定封装的get请求： 'session.get(...)'
    def get_item(self, target: Target, *, timeout: float | None = None) -> dict[str, object]:
        sku = quote(target.seller_sku, safe="")
        url = f"{self.base_url}/api/sp/listings/{sku}"
        params = {"shop_code": target.shop_code, "marketplace_id": target.marketplace_id}
        headers = {"X-API-Key": self._api_key}
        try:
            if timeout is not None and self._session is None:
                response = anyio.run(self._bounded_get, url, params, headers, min(timeout, self._get_timeout[1]))
            else:
                limits = self._get_timeout if timeout is None else tuple(min(t, timeout) for t in self._get_timeout)
                with self._connection() as session:
                    self._start()
                    # 最外层发送并接收响应
                    response = session.get(url, params=params, headers=headers, timeout=limits, allow_redirects=False)
        except (requests.Timeout, httpx.TimeoutException, TimeoutError):
            raise UpstreamError("Listing query timed out", timed_out=True) from None
        except (requests.RequestException, httpx.HTTPError):
            raise UpstreamError("刊登服务查询连接异常") from None
        data = self._unwrap(response)
        body = data.get("body")
        if not isinstance(body, dict):
            raise UpstreamError("刊登服务未返回有效的 Listing 数据", http_status=response.status_code)
        return body

    # 固定封装的get请求： 'session.post(...)'
    def modify_price(self, target: Target, new_price: Decimal) -> dict[str, object]:
        if not new_price.is_finite() or new_price <= 0:
            raise UpstreamError("无效的写入金额", known_not_submitted=True)
        # Encode Decimal as a JSON number without converting the amount to float.
        fields = json.dumps({
            "shop_code": target.shop_code,
            "marketplace_id": target.marketplace_id,
            "sku": target.seller_sku,
            "confirm": True,
        })
        payload = fields[:-1] + ', "new_price": ' + format(new_price, "f") + "}"
        try:
            with self._connection() as session:
                try:
                    self._start()
                    response = session.post(
                        f"{self.base_url}/api/sp/price",
                        data=payload,
                        headers={"X-API-Key": self._api_key, "Content-Type": "application/json"},
                        timeout=self._post_timeout,
                        allow_redirects=False,
                    )
                except requests.Timeout:
                    raise UpstreamError("Price submission timed out", timed_out=True, detected_at=time()) from None
                except requests.RequestException:
                    raise UpstreamError("暂时无法确认刊登服务是否收到改价", detected_at=time()) from None
                received_at = time()
        except requests.RequestException:
            raise UpstreamError("暂时无法确认刊登服务是否收到改价", detected_at=time()) from None
        return SubmissionResponse(self._unwrap(response), received_at)

    def _unwrap(self, response: requests.Response | httpx.Response) -> dict[str, object]:
        status = response.status_code
        if status == 429:
            detected = time()
            raise UpstreamError("Rate limited", http_status=status, detected_at=detected,
                                retry_at=retry_after(response.headers.get("Retry-After"), detected, cap=RETRY_AFTER_CAP))
        try:
            body = response.json(parse_float=Decimal)
        except (ValueError, DecimalException, RecursionError):
            body = None
        if isinstance(body, dict):
            code = body.get("code")
            message = body.get("msg")
            data = body.get("data")
            if isinstance(data, dict):
                data = self._sanitize_issues(data)
                if isinstance(data.get("body"), dict):
                    data = {**data, "body": self._sanitize_issues(data["body"])}
            if status == 200 and type(code) is int and code == 0 and isinstance(data, dict):
                return data
        else:
            code = message = data = None
        raise UpstreamError(
            "刊登服务返回异常",
            http_status=status,
            server_code=code if type(code) in {int, str} else None,
            server_msg=safe_text(message, self._api_key) if isinstance(message, str) else None,
            data=data if isinstance(data, dict) else None,
            # The documented API rejects an invalid service credential before processing.
            known_not_submitted=status == 401,
        )

    def _sanitize_issues(self, data: dict[str, object]) -> dict[str, object]:
        if "issues" in data:
            return {**data, "issues": list(normalize_issues(data["issues"], self._api_key))}
        return data
