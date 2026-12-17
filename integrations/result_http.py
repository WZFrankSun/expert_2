import json
from contextlib import nullcontext
from dataclasses import dataclass
from urllib.parse import urlsplit

import requests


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
        self._success_code = success_code
        self._retry_codes = retry_codes

    def _acknowledgement(self, response: requests.Response) -> DeliveryAttempt:
        status = response.status_code
        if not 200 <= status < 300:
            return DeliveryAttempt(False, status in {408, 429} or status >= 500, status, f"HTTP_{status}")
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

    def send(self, result: dict[str, object]) -> DeliveryAttempt:
        connection = nullcontext(self._session) if self._session is not None else requests.Session()
        try:
            with connection as session, session.post(
                self._url, json=result, headers=self._headers, timeout=self._timeout,
                allow_redirects=False, stream=True,
            ) as response:
                return self._acknowledgement(response)
        except requests.Timeout:
            return DeliveryAttempt(False, True, error="TIMEOUT")
        except requests.RequestException:
            return DeliveryAttempt(False, True, error="TRANSPORT_ERROR")
