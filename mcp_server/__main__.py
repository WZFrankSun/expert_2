import os

import uvicorn

from .server import build_app
from .settings import load_settings


def main() -> None:
    try:
        settings = load_settings(os.environ)
        app = build_app(settings)
    except ValueError as exc:
        raise SystemExit(f"Invalid MCP configuration: {exc}") from None
    uvicorn.run(
        app, host=settings.bind_host, port=settings.port,
        workers=1, proxy_headers=False,
    )


if __name__ == "__main__":
    main()
