"""T17 persistent-volume recovery on a disposable Docker volume. Runs only with P1_DOCKER_TEST=1.

Each phase runs in a new `--rm` container (no network, read-only code, no repository, database or Docker
socket mounted), so a container is deleted between phases while the named volume is remounted.
"""

import json
import os
import shutil
import subprocess
import tempfile
import unittest
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
IMAGE = os.environ.get("P1_TEST_IMAGE", "python:3.14-slim")
MODULES = ("__init__", "durable", "fault_store", "faults", "notices", "notice_store", "notice_spool",
           "control_store", "outcomes")
ENABLED = os.environ.get("P1_DOCKER_TEST") == "1"


def docker(*args, check=True, input=None):
    result = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=180, input=input)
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
        (code / "pricing").mkdir()
        for name in MODULES:
            shutil.copy(ROOT / "pricing" / f"{name}.py", code / "pricing" / f"{name}.py")
        shutil.copy(Path(__file__).with_name("volume_scenario.py"), code / "volume_scenario.py")
        self.code = code
        self.volumes = []
        self.addCleanup(self.cleanup)

    def cleanup(self):
        listed = docker("volume", "ls", "-q", "--filter", f"label=p1.test.owner={self.owner}", check=False)
        for name in listed.stdout.split():
            docker("volume", "rm", "-f", name, check=False)

    def volume(self) -> str:
        name = f"{self.owner}-{len(self.volumes)}"
        docker("volume", "create", "--label", f"p1.test.owner={self.owner}", name)
        self.volumes.append(name)
        return name

    def phase(self, volume: str, phase: str, *, expect_exit: int = 0) -> dict:
        result = docker(
            "run", "--rm", "--pull", "never", "--network", "none", "--label", f"p1.test.owner={self.owner}",
            "--read-only", "--tmpfs", "/tmp", "-e", f"P1_VOLUME_ID={volume}", "-e", "PYTHONPATH=/app",
            "-v", f"{self.code}:/app:ro", "-v", f"{volume}:/state", "-w", "/app",
            IMAGE, "python", "-B", "volume_scenario.py", phase, check=False,
        )
        self.assertEqual(result.returncode, expect_exit, result.stderr[-1500:])
        return json.loads(result.stdout.strip().splitlines()[-1])

    def test_rebuild_restores_faults_pause_budget_and_spool(self):
        volume = self.volume()
        seeded = self.phase(volume, "seed")  # Normal stop.
        self.assertEqual(seeded["receipt"], "SPOOLED")
        self.assertFalse(seeded["unsafe"])
        self.assertEqual(len(seeded["pending_files"]), 1)
        self.assertEqual(seeded["notices"], {})
        crashed = self.phase(volume, "interrupt", expect_exit=137)  # Abnormal exit during transfer.
        self.assertTrue(crashed["crashed_after_insert"])
        self.assertEqual(crashed["pending_files"], seeded["pending_files"])
        restored = self.phase(volume, "verify")  # New container, same volume.
        self.assertFalse(restored["unsafe"])
        for key in ("journal", "states", "pause_history", "original"):
            self.assertEqual(restored[key], seeded[key], key)
        self.assertEqual(restored["states"]["DB"], 100.0)
        self.assertEqual(restored["states"]["GET"], 114.0)
        self.assertTrue(restored["manual_paused"])
        self.assertEqual(restored["reconciled"], [1, 0])
        self.assertEqual(restored["pending_files"], [])
        self.assertEqual(list(restored["notices"].values()), [seeded["original"]])
        again = self.phase(volume, "verify")
        self.assertEqual((again["reconciled"], again["notices"]), ([0, 0], restored["notices"]))

    def test_missing_volume_refuses_without_writing(self):
        probed = self.phase(self.volume(), "probe")
        self.assertTrue(probed["unsafe"])
        self.assertEqual(probed["receipt"], "FAILED")
        self.assertIsNone(probed["journal_files"])

    def test_corrupt_journal_stops_fault_store(self):
        volume = self.volume()
        self.phase(volume, "seed")
        docker("run", "--rm", "--pull", "never", "--network", "none", "--label", f"p1.test.owner={self.owner}",
               "-v", f"{volume}:/state", IMAGE, "sh", "-c",
               "f=$(ls /state/journal/fault-*.json | head -n 1); printf x >> \"$f\"")
        self.assertTrue(self.phase(volume, "probe")["unsafe"])
