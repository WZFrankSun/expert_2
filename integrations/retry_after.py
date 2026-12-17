from datetime import timezone
from email.utils import parsedate_to_datetime
from math import isfinite


def retry_after(value: str | None, now: float) -> float | None:
    if not value:
        return None
    text = value.strip()
    try:
        if text.isascii() and text.isdecimal():
            deadline = now + float(text)
        else:
            date = parsedate_to_datetime(text)
            deadline = (date if date.tzinfo else date.replace(tzinfo=timezone.utc)).timestamp()
        return deadline if isfinite(deadline) and deadline >= now else None
    except (ValueError, TypeError, OSError, OverflowError):
        return None
