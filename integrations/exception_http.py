from collections.abc import Callable
from time import time
from urllib.parse import urlsplit

import requests

from .result_http import DeliveryAttempt
from .retry_after import retry_after


class ExceptionHttpClient:
    """Independent exception protocol. Only an explicit positive acknowledgement succeeds."""

    def __init__(self, url: str, *, token: str, acknowledge: Callable[[bytes], bool | str],
                 clock: Callable[[], float] = time):
        parts = urlsplit(url)
        if (parts.scheme not in ("http", "https") or not parts.hostname or parts.username is not None
                or parts.password is not None or parts.fragment or parts.query or not token.strip()):
            raise ValueError("Invalid exception endpoint or authentication")
        self.url = url
        self.headers = {"Content-Type": "application/json", "Authorization": f"Bearer {token}"}
        self.acknowledge = acknowledge
        self.clock = clock

    def send(self, payload: bytes) -> DeliveryAttempt:
        try:
            with requests.Session() as session, session.post(
                self.url, data=payload, headers=self.headers, timeout=(2, 5), stream=True, allow_redirects=False,
            ) as response:
                status = response.status_code
                if not 200 <= status < 300:
                    wait = retry_after(response.headers.get("Retry-After"), self.clock()) if status == 429 else None
                    return DeliveryAttempt(False, status in (408, 429) or 500 <= status < 600,
                                           status, f"HTTP_{status}", wait)
                body = bytearray()
                for chunk in response.iter_content(chunk_size=4096):
                    if len(body) + len(chunk) > 65536:
                        return DeliveryAttempt(False, False, status, "INVALID_ACK")
                    body.extend(chunk)
                # True = accepted, "RETRY" = explicitly temporary, False = rejected/unknown.
                ack = self.acknowledge(bytes(body))
                if ack is True:
                    return DeliveryAttempt(True, False, status)
                return DeliveryAttempt(False, ack == "RETRY", status, "TEMPORARY" if ack == "RETRY" else "INVALID_ACK")
        except requests.RequestException:
            return DeliveryAttempt(False, True, error="TRANSPORT_ERROR")
        except (ValueError, KeyError, TypeError, RecursionError):
            return DeliveryAttempt(False, False, error="INVALID_ACK")
