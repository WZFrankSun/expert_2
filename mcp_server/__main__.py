import os
import sys

import uvicorn

from .logs import configure
from .server import build_app
from .settings import load_settings


# 失去单活实例锁后的退出码（EX_TEMPFAIL）：非 0，供 Docker 或服务管理器识别并重启。
INSTANCE_LOST = 75
# 失锁退出时等待在途 HTTP 连接的上限（秒），避免长连接拖住进程。
_EXIT_GRACE = 10


def serve(app, host: str, port: int) -> int:
    """运行服务直到正常停止或失去实例锁，返回进程退出码。"""
    server = uvicorn.Server(uvicorn.Config(app, host=host, port=port, workers=1, proxy_headers=False,
                                           log_config=None))  # 统一使用 logs.configure 的格式和文件

    def request_exit():
        server.config.timeout_graceful_shutdown = _EXIT_GRACE
        server.should_exit = True

    app.state.request_exit = request_exit
    try:
        server.run()
    except KeyboardInterrupt:
        pass
    if app.state.instance_lost:
        return INSTANCE_LOST
    return 0 if server.started else 3  # 3 与 uvicorn.run 的启动失败退出码一致


def main() -> None:
    try:
        settings = load_settings(os.environ)
        configure(settings.log_level, settings.log_dir)
        app = build_app(settings)
    except ValueError as exc:
        raise SystemExit(f"Invalid MCP configuration: {exc}") from None
    sys.exit(serve(app, settings.bind_host, settings.port))


if __name__ == "__main__":
    main()
