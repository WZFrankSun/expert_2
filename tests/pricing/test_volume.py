"""T17 persistent-volume recovery on a disposable Docker volume. Runs only with P1_DOCKER_TEST=1.

Each phase runs in a new `--rm` container (read-only code, no repository or Docker socket mounted), so a
container is deleted between phases while the named volume is remounted. Phases that need the database join
the network of the local MySQL test container and use a random, per-test database; all other phases have no
network at all, which makes the database outage real.
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
import uuid
from pathlib import Path

import pymysql

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "tests" / "support")]

from db import migrate
from mysql_env import create_test_database, drop_test_database, load_config
from pricing.control_store import ControlStore
from pricing.db.pool import ConnectParams, make_pool
from pricing.db.tx import tx

IMAGE = os.environ.get("P1_TEST_IMAGE", "python:3.14-slim")
MODULES = ("__init__", "durable", "fault_store", "faults", "notices", "notice_store", "notice_spool",
           "control_store", "outcomes", "db/__init__", "db/errors", "db/pool", "db/tx")
ENABLED = os.environ.get("P1_DOCKER_TEST") == "1"


def docker(*args, check=True, env=None):
    result = subprocess.run(["docker", *args], capture_output=True, text=True, encoding="utf-8", timeout=180,
                            env={**os.environ, **(env or {})})
    if check and result.returncode:
        raise AssertionError(f"docker {args[0]} failed: {result.stderr.strip()[:500]}")
    return result


@unittest.skipUnless(ENABLED, "set P1_DOCKER_TEST=1 with a local Docker engine and image")
class VolumeTests(unittest.TestCase):
    def setUp(self):
        self.owner = "p1-" + uuid.uuid4().hex[:12]
        if docker("image", "inspect", IMAGE, check=False).returncode:
            self.skipTest(f"local image {IMAGE} missing; this test never pulls")
        code = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (code / "pricing" / "db").mkdir(parents=True)
        shutil.copytree(Path(pymysql.__file__).parent, code / "pymysql", ignore=shutil.ignore_patterns("__pycache__"))
        for name in MODULES:
            shutil.copy(ROOT / "pricing" / f"{name}.py", code / "pricing" / f"{name}.py")
        shutil.copy(Path(__file__).with_name("volume_scenario.py"), code / "volume_scenario.py")
        self.code = code
        self.volumes = []
        self.addCleanup(self.cleanup)
        self.config = load_config()
        published = docker("ps", "-q", "--filter", f"publish={self.config.port}").stdout.split()
        self.assertEqual(len(published), 1, "the MySQL test server must be one local container")
        self.server = published[0]

    def database(self):
        """A random database of this test only, dropped afterwards."""
        database = create_test_database()
        self.addCleanup(drop_test_database, database)
        migrate.apply(database.connect)
        self.pool = make_pool(ConnectParams(self.config.host, self.config.port, self.config.user,
                                            self.config.password, database.name), 2)
        self.addCleanup(self.pool.close)
        self.credentials = dict(P1_MYSQL_USER=self.config.user, P1_MYSQL_PASSWORD=self.config.password,
                                P1_MYSQL_DATABASE=database.name)

    def cleanup(self):
        listed = docker("volume", "ls", "-q", "--filter", f"label=p1.test.owner={self.owner}", check=False)
        for name in listed.stdout.split():
            docker("volume", "rm", "-f", name, check=False)

    def volume(self) -> str:
        name = f"{self.owner}-{len(self.volumes)}"
        docker("volume", "create", "--label", f"p1.test.owner={self.owner}", name)
        self.volumes.append(name)
        return name

    def phase(self, volume: str, phase: str, *, expect_exit: int = 0, database=False, read_only=False) -> dict:
        env = self.credentials if database else {}
        result = docker(
            "run", "--rm", "--pull", "never", "--network", f"container:{self.server}" if database else "none",
            "--label", f"p1.test.owner={self.owner}", "--read-only", "--tmpfs", "/tmp",
            "-e", f"P1_VOLUME_ID={volume}", "-e", "PYTHONPATH=/app", "-e", "PYTHONUTF8=1",
            *(arg for name in env for arg in ("-e", name)),  # Names only: values never reach the command line.
            "-v", f"{self.code}:/app:ro", "-v", f"{volume}:/state" + (":ro" if read_only else ""), "-w", "/app",
            IMAGE, "python", "-B", "volume_scenario.py", phase, check=False, env=env,
        )
        self.assertEqual(result.returncode, expect_exit, result.stderr[-1500:])
        return json.loads(result.stdout.strip().splitlines()[-1])

    def test_rebuild_restores_faults_pause_budget_and_spool(self):
        volume = self.volume()
        self.database()
        ControlStore(self.pool).set_paused(True, "volume-ops")
        seeded = self.phase(volume, "seed")  # Database unreachable, normal stop.
        self.assertEqual(seeded["receipt"], "SPOOLED")
        self.assertFalse(seeded["unsafe"])
        self.assertEqual(len(seeded["pending_files"]), 1)
        with tx(self.pool) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM exception_notices").fetchone()[0], 0)
        crashed = self.phase(volume, "interrupt", expect_exit=137, database=True)  # Abnormal exit during transfer.
        self.assertTrue(crashed["crashed_after_insert"])
        self.assertEqual(crashed["pending_files"], seeded["pending_files"])
        restored = self.phase(volume, "verify", database=True)  # New container, same volume.
        self.assertFalse(restored["unsafe"])
        for key in ("journal", "states", "pause_history", "original"):
            self.assertEqual(restored[key], seeded[key], key)
        self.assertEqual(restored["states"]["DB"], 100.0)
        self.assertEqual(restored["states"]["GET"], 114.0)
        self.assertTrue(restored["manual_paused"])
        self.assertEqual(restored["reconciled"], [1, 0])
        self.assertEqual(restored["pending_files"], [])
        self.assertEqual(list(restored["notices"].values()), [seeded["original"]])
        again = self.phase(volume, "verify", database=True)
        self.assertEqual((again["reconciled"], again["notices"]), ([0, 0], restored["notices"]))

    def test_missing_volume_refuses_without_writing(self):
        probed = self.phase(self.volume(), "probe")
        self.assertTrue(probed["unsafe"])
        self.assertEqual(probed["receipt"], "FAILED")
        self.assertIsNone(probed["journal_files"])

    def shell(self, volume: str, script: str) -> None:
        docker("run", "--rm", "--pull", "never", "--network", "none", "--label", f"p1.test.owner={self.owner}",
               "-v", f"{volume}:/state", IMAGE, "sh", "-c", script)

    def test_corrupt_journal_stops_fault_store(self):
        volume = self.volume()
        self.phase(volume, "seed")
        self.shell(volume, "f=$(ls /state/journal/fault-*.json | head -n 1); printf x >> \"$f\"")
        self.assertTrue(self.phase(volume, "probe")["unsafe"])

    def test_startup_check_refuses_an_unusable_volume(self):
        volume = self.volume()
        self.assertIn("不存在", self.phase(volume, "startup")["refused"])
        self.phase(volume, "seed")
        self.assertEqual(self.phase(volume, "startup"), {"refused": None, "damaged": [], "leftover": []})
        self.assertIn("不可写", self.phase(volume, "startup", read_only=True)["refused"])
        self.shell(volume, "f=$(ls /state/journal/*.pending); printf x >> \"$f\"")
        self.assertEqual(len(self.phase(volume, "startup")["damaged"]), 1)
        self.shell(volume, "chmod 0755 /state/journal")
        self.assertIn("权限", self.phase(volume, "startup")["refused"])
