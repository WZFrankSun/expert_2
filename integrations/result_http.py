import json
from contextlib import contextmanager
from copy import copy
from threading import Lock
from time import time
from dataclasses import dataclass
from urllib.parse import urlsplit

import requests

from .retry_after import retry_after


# Longest wait a result receiver may impose through Retry-After (seconds).
RETRY_AFTER_CAP = 300.0


@dataclass(frozen=True)
class DeliveryAttempt:
    delivered: bool
    retryable: bool
    http_status: int | None = None
    error: str | None = None
    retry_at: float | None = None


class ResultHttpClient:
    def __init__(
        self,
        url: str,
        *,
        token: str | None = None,
        success_code: int | None = None,
        retry_codes: frozenset[int] = frozenset(),
        timeout: tuple[float, float] = (2.0, 5.0),
        session: requests.Session | None = None,
    ):
        parts = urlsplit(url)
        if parts.scheme not in {"http", "https"} or not parts.hostname:
            raise ValueError("Result URL must name an HTTP(S) endpoint")
        if parts.username is not None or parts.password is not None or parts.fragment or parts.query:
            raise ValueError("Result URL cannot contain credentials, a fragment or a query")
        self._url = url
        self._headers = {"Authorization": f"Bearer {token}"} if token else {}
        self._timeout = timeout
        self._session = session
        self._session_lock = Lock()
        self._start = lambda: None
        self._success_code = success_code
        self._retry_codes = retry_codes

    def _acknowledgement(self, response: requests.Response) -> DeliveryAttempt:
        status = response.status_code
        if status == 429:
            wait = retry_after(response.headers.get("Retry-After"), time(), cap=RETRY_AFTER_CAP)
            return DeliveryAttempt(False, True, status, "HTTP_429", wait)
        if not 200 <= status < 300:
            return DeliveryAttempt(False, status == 408 or status >= 500, status, f"HTTP_{status}")
        if self._success_code is None:
            return DeliveryAttempt(True, False, status)
        # Optional JSON contract. Never persist the receiver's raw response.
        invalid = DeliveryAttempt(False, False, status, "INVALID_ACK")
        payload = bytearray()
        try:
            for chunk in response.iter_content(chunk_size=4096):
                if len(payload) + len(chunk) > 65536:
                    return invalid
                payload.extend(chunk)
            body = json.loads(payload)
        except (ValueError, RecursionError):
            return invalid
        code = body.get("code") if isinstance(body, dict) else None
        if type(code) is not int:
            return invalid
        if code != self._success_code:
            return DeliveryAttempt(False, code in self._retry_codes, status, f"BUSINESS_{code}")
        return DeliveryAttempt(True, False, status)

    def with_start(self, start):
        client = copy(self)
        client._start = start
        return client

    @contextmanager
    def _connection(self):
        if self._session is None:
            with requests.Session() as session:
                self._start()
                yield session
        else:
            with self._session_lock:
                self._start()
                yield self._session

    def send(self, result: dict[str, object]) -> DeliveryAttempt:
        try:
            with self._connection() as session, session.post(
                self._url, json=result, headers=self._headers, timeout=self._timeout,
                allow_redirects=False, stream=True,
            ) as response:
                return self._acknowledgement(response)
        except requests.Timeout:
            return DeliveryAttempt(False, True, error="TIMEOUT")
        except requests.RequestException:
            return DeliveryAttempt(False, True, error="TRANSPORT_ERROR")
