import importlib.util
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import sp_atomic_client

CONFIG = Path(__file__).resolve().parents[2] / "config.py"


def load_config(dotenv: str | None, **environ: str):
    """在临时目录中加载 config.py 的副本，不读取项目真实的 .env。"""
    with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, environ, clear=True):
        copy = Path(shutil.copy(CONFIG, tmp))
        if dotenv is not None:
            Path(tmp, ".env").write_text(dotenv, encoding="utf-8")
        spec = importlib.util.spec_from_file_location("config_under_test", copy)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module


class ConfigSourceTests(unittest.TestCase):
    DOTENV = "SP_BASE_URL=http://dotenv.example:1\nSP_API_KEY=dotenv-key\n"

    def test_dotenv_supplies_address_and_key(self):
        cfg = load_config(self.DOTENV)
        self.assertEqual((cfg.BASE_URL, cfg.API_KEY), ("http://dotenv.example:1", "dotenv-key"))

    def test_process_environment_wins_over_dotenv(self):
        cfg = load_config(self.DOTENV, SP_BASE_URL="http://process.example:2", SP_API_KEY="process-key")
        self.assertEqual((cfg.BASE_URL, cfg.API_KEY), ("http://process.example:2", "process-key"))

    def test_missing_address_has_no_built_in_default(self):
        self.assertEqual(load_config(None).BASE_URL, "")


class MissingAddressTests(unittest.TestCase):
    def test_client_refuses_before_sending(self):
        client = sp_atomic_client.AtomicClient()
        calls = {
            "get": lambda: client.get_item("shop", "SKU", "market"),
            "post": lambda: client.modify_price("shop", "SKU", "market", 1.0),
        }
        for method, call in calls.items():
            with (self.subTest(method=method), patch.object(sp_atomic_client.cfg, "BASE_URL", ""),
                  patch.object(sp_atomic_client.cfg, "API_KEY", "test"),
                  patch.object(sp_atomic_client.requests, method) as send):
                with self.assertRaisesRegex(AssertionError, "SP_BASE_URL"):
                    call()
                send.assert_not_called()


if __name__ == "__main__":
    unittest.main()
