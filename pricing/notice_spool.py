"""Recoverable notification spool. Only the serving instance owns this directory."""
import logging
from hashlib import sha256
from threading import RLock

from .notices import NoticeEvent, SaveReceipt

_LOG = logging.getLogger(__name__)
_LOCKS = tuple(RLock() for _ in range(64))


def _key(event):
    return sha256(event.event_id.encode()).hexdigest()


def _lock(key):
    return _LOCKS[int(key[:2], 16) % len(_LOCKS)]


def _header(raw):
    return f"1:{len(raw)}:{sha256(raw).hexdigest()}\n".encode()


def damaged(files) -> list[str]:
    """列出内容与摘要不符的暂存通知；文件原样保留，供人工核对。"""
    names = []
    for path in files.root.glob("*.pending"):
        header, _, raw = path.read_bytes().partition(b"\n")
        if header + b"\n" != _header(raw):
            names.append(path.name)
    return sorted(names)


def save(store, files, event: NoticeEvent) -> SaveReceipt:
    key = _key(event)
    raw = event.encode()
    header = _header(raw)
    writing = False
    with _lock(key):
        try:
            files.check()
            identity = files.path(key + ".identity")
            pending = files.path(key + ".pending")
            if identity.exists() and identity.read_bytes() != header:
                return SaveReceipt.CONFLICT
            if pending.exists():
                if not identity.exists() or pending.read_bytes() != header + raw:
                    raise ValueError("Damaged spool")
                files.publish(pending.name, header + raw)
                return SaveReceipt.DUPLICATE_SPOOL
            # A crash during the first DB check must not authorize a conflicting
            # spool record until the database can be checked again.
            guard = files.path(key + ".checking")
            unresolved = guard.exists()
            if not unresolved and not identity.exists():
                files.publish(guard.name, b"checking")
            result = SaveReceipt(store.insert(event))
            if result in (SaveReceipt.STORED, SaveReceipt.DUPLICATE_DB):
                files.publish(identity.name, header)
                if guard.exists():
                    files.complete(guard.name)
                return result
            if result != SaveReceipt.UNAVAILABLE:
                return result
            if unresolved:
                return SaveReceipt.UNKNOWN
            files.publish(identity.name, header)
            if guard.exists():
                files.complete(guard.name)
            writing = True
            files.publish(pending.name, header + raw)
            return SaveReceipt.SPOOLED
        except OSError:
            _LOG.error("Notice volume unavailable or write incomplete")
            return SaveReceipt.INCOMPLETE if writing else SaveReceipt.FAILED
        except (ValueError, TypeError):
            _LOG.error("Notice storage integrity failure")
            return SaveReceipt.UNKNOWN


def reconcile(store, files, source_id: str) -> int:
    count = 0
    files.check()
    for path in files.root.glob("*.pending"):
        try:
            key = path.stem
            with _lock(key):
                raw = files.path(path.name).read_bytes().split(b"\n", 1)[1]
                event = NoticeEvent.decode(raw)
                if event.source_id != source_id:
                    continue
                if _key(event) != key or save(store, files, event) != SaveReceipt.DUPLICATE_SPOOL:
                    raise ValueError("Invalid pending notice")
                if store.insert(event) in (SaveReceipt.STORED, SaveReceipt.DUPLICATE_DB):
                    files.complete(path.name)
                    count += 1
                else:
                    _LOG.error("Notice transfer not confirmed")
        except (OSError, ValueError, IndexError, KeyError, TypeError, OverflowError):
            _LOG.error("Incomplete or corrupt notice transfer")
    return count
