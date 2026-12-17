"""Atomic publication on a provisioned, private persistent volume."""
import os
import re
import tempfile
from pathlib import Path


class DurableFiles:
    def __init__(self, root: Path, volume_id: str):
        self.root = root
        self.volume_id = volume_id

    def check(self) -> None:
        marker = self.root / ".volume-id"
        if (not self.volume_id or not self.root.is_absolute() or any(p.is_symlink() or p.is_junction() for p in (self.root, *self.root.parents))
                or marker.is_symlink() or marker.read_text(encoding="utf8").strip() != self.volume_id):
            raise OSError("Unverified volume")
        if os.name == "posix":
            info = self.root.stat()
            if info.st_uid != os.geteuid() or info.st_mode & 0o077:
                raise PermissionError("Private directory required")

    def path(self, key: str) -> Path:
        if not re.fullmatch(r"[a-z0-9][a-z0-9.-]*", key):
            raise ValueError("Invalid storage key")
        path = self.root / key
        if path.is_symlink():
            raise OSError("Unexpected link")
        return path

    @staticmethod
    def _write(file, body):
        file.write(body)
        file.flush()

    @staticmethod
    def _sync(file):
        os.fsync(file.fileno())

    @staticmethod
    def _publish(tmp, dest):
        if os.name == "nt":
            import ctypes
            # MOVEFILE_WRITE_THROUGH, without REPLACE_EXISTING.
            if not ctypes.windll.kernel32.MoveFileExW(str(tmp), str(dest), 8):
                raise ctypes.WinError()
        else:
            os.link(tmp, dest)

    def _barrier(self):
        if os.name != "nt":
            fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        self.check()

    def publish(self, key: str, body: bytes) -> None:
        self.check()
        dest = self.path(key)
        if not dest.exists():
            fd, name = tempfile.mkstemp(dir=self.root, suffix=".partial")
            try:
                with os.fdopen(fd, "wb") as file:
                    self._write(file, body)
                    self._sync(file)
                self._publish(name, dest)
            finally:
                Path(name).unlink(missing_ok=True)
        self._barrier()
        if dest.read_bytes() != body:
            raise ValueError("Inconsistent persistent record")

    def complete(self, key: str) -> None:
        self.check()
        self.path(key).unlink()
        self._barrier()
