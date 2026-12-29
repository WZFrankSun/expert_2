"""让 mcp_server/tests 下的测试使用 tests/support 中的 MySQL 测试基类。"""
import sys
from pathlib import Path

import anyio

from mcp_server.tools import answer_tool

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests" / "support"))

from db_case import MySQLTestCase  # noqa: E402,F401


def call_pricing_tool(*args):
    """同步调用一次 MCP 工具，等待结果时使用真实时间。"""
    return anyio.run(answer_tool, *args)
