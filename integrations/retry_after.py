import logging
from datetime import timezone
from email.utils import parsedate_to_datetime
from math import isfinite


def retry_after(value: str | None, now: float, *, cap: float | None = None) -> float | None:
    """Parse Retry-After seconds or an HTTP date. A cap bounds how long the server may defer us."""
    if not value:
        return None
    text = value.strip()
    try:
        if text.isascii() and text.isdecimal():
            deadline = now + float(text)
        else:
            date = parsedate_to_datetime(text)
            deadline = (date if date.tzinfo else date.replace(tzinfo=timezone.utc)).timestamp()
    except (ValueError, TypeError, OSError, OverflowError):
        return None
    if not isfinite(deadline) or deadline < now:
        return None
    if cap is not None and deadline > now + cap:
        logging.getLogger(__name__).warning("Retry-After capped requested=%.0fs cap=%.0fs", deadline - now, cap)
        return now + cap
    return deadline
