"""让 mcp_server/tests 下的测试使用 tests/support 中的 MySQL 测试基类。"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tests" / "support"))

from db_case import MySQLTestCase  # noqa: E402,F401
