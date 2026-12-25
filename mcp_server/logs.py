"""运行日志：终端和文件输出相同的普通文本，每条一行。日志写不进去时只告警，业务照常运行。"""
import logging
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from time import monotonic

LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
FILE_NAME = "service.log"
MAX_BYTES = 20 * 1024 * 1024
BACKUPS = 10
# LOG_LEVEL 只作用于本项目模块；第三方库保持 WARNING，避免带出请求细节。
PROJECT_LOGGERS = ("mcp_server", "mcp.call", "pricing", "mq", "integrations", "db")

_BEIJING = timezone(timedelta(hours=8))
_HISTORY = re.compile(r"service-\d{8}-\d{6}-\d{6}\.log")
# 写入或轮转持续失败时，告警和重试轮转的最短间隔（秒）。
_RETRY_SECONDS = 60.0


class LineFormatter(logging.Formatter):
    """北京时间、级别、模块、消息；换行和控制字符一律转义，保证一条日志只占一行。"""

    def __init__(self):
        super().__init__("%(asctime)s %(levelname)-7s %(name)s %(message)s")

    def formatTime(self, record, datefmt=None):
        return datetime.fromtimestamp(record.created, _BEIJING).isoformat(" ", "seconds")

    def format(self, record):
        line = super().format(record)
        if line.isprintable():
            return line
        return "".join(c if c.isprintable() else c.encode("unicode_escape").decode("ascii") for c in line)


class LogFile(RotatingFileHandler):
    """按大小轮转的日志文件。

    历史文件以轮转时间命名，每次只重命名一个文件。标准库的编号方式要逐个移动历史文件，
    Windows 上日志被其他程序打开时会移动到一半失败，反复重试会把历史日志逐个删掉。
    """

    _BLOCKED = "日志文件轮转失败，继续写入当前文件"

    def __init__(self, directory: Path):
        super().__init__(directory / FILE_NAME, maxBytes=MAX_BYTES, backupCount=BACKUPS, encoding="utf-8")
        self._alerted: dict[str, float] = {}

    def _alert(self, text: str, exc: BaseException | None) -> None:
        """直接写终端，不经过 logging，避免日志故障时递归；同类告警限频。"""
        now = monotonic()
        if now < self._alerted.get(text, 0):
            return
        self._alerted[text] = now + _RETRY_SECONDS
        record = logging.LogRecord(__name__, logging.WARNING, "", 0, "%s error=%s errno=%s", (
            text, type(exc).__name__, getattr(exc, "errno", None)), None)
        try:
            print(LineFormatter().format(record), file=sys.stderr, flush=True)
        except (OSError, ValueError, AttributeError):
            pass  # 终端也不可用时放弃告警，不影响业务。

    def handleError(self, record):
        self._alert("日志文件写入失败，仅输出到终端", sys.exc_info()[1])

    def shouldRollover(self, record):
        return monotonic() >= self._alerted.get(self._BLOCKED, 0) and super().shouldRollover(record)

    def doRollover(self):
        if self.stream:
            self.stream.close()
            self.stream = None
        current = Path(self.baseFilename)
        try:
            os.rename(current, current.with_name(f"service-{datetime.now(_BEIJING):%Y%m%d-%H%M%S-%f}.log"))
        except OSError as exc:
            self._alert(self._BLOCKED, exc)
        else:
            self._remove_old(current.parent)
        self.stream = self._open()

    def _remove_old(self, directory: Path) -> None:
        """只删除本服务按固定格式命名的历史文件；正被占用的留到下次轮转再删。"""
        history = sorted(p for p in directory.iterdir() if _HISTORY.fullmatch(p.name))
        for path in history[:-self.backupCount]:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                pass


class _DropQuery(logging.Filter):
    """访问日志只保留路径：查询串可能被误填凭证。"""

    def filter(self, record):
        if isinstance(record.args, tuple) and len(record.args) == 5:
            record.args = (*record.args[:2], str(record.args[2]).partition("?")[0], *record.args[3:])
        return True


def configure(level: str, directory: Path) -> None:
    """服务进程启动时调用一次。日志目录不可用时降级为只输出到终端并告警，不阻止启动。"""
    root = logging.getLogger()
    for handler in root.handlers[:]:
        root.removeHandler(handler)
        handler.close()
    handlers: list[logging.Handler] = [logging.StreamHandler()]
    failure = None
    try:
        directory.mkdir(parents=True, exist_ok=True)
        handlers.append(LogFile(directory))
    except OSError as exc:
        failure = exc
    for handler in handlers:
        handler.setFormatter(LineFormatter())
        root.addHandler(handler)
    root.setLevel(logging.WARNING)
    for name in PROJECT_LOGGERS:
        logging.getLogger(name).setLevel(level)
    logging.getLogger("uvicorn").setLevel(logging.INFO)
    access = logging.getLogger("uvicorn.access")
    access.filters[:] = [_DropQuery()]
    if failure is not None:
        logging.getLogger(__name__).warning(
            "LOG_DIR 不可用，日志仅输出到终端 dir=%s error=%s errno=%s", directory, type(failure).__name__, failure.errno)
