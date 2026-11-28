"""Installer compatibility checks must reject the wrong ABI before copying files."""

import json
import platform
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class PackagingCompatibility(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="pgra-package-test-")
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.config = self.root / "pg_config"

    def check_version(self, version, build=None):
        self.config.write_text(
            f"#!{sys.executable}\nprint({('PostgreSQL ' + version)!r})\n"
        )
        self.config.chmod(0o755)
        args = [sys.executable, ROOT / "scripts/postgres.py", self.config]
        if build is not None:
            manifest = self.root / "BUILD.json"
            manifest.write_text(json.dumps(build))
            args.extend(["--build", manifest])
        return subprocess.run(args, text=True, capture_output=True)

    def test_each_supported_major(self):
        for version in ("15.10", "16.6", "17.2", "18.7", "19.0"):
            with self.subTest(version=version):
                result = self.check_version(version)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(
                    result.stdout.strip(), f"{version.split('.')[0]} {version}"
                )

    def test_unsupported_minors_and_prereleases(self):
        for version in ("14.20", "15.9", "16.5", "17.1", "18.6", "19beta1", "20.0"):
            with self.subTest(version=version):
                self.assertNotEqual(self.check_version(version).returncode, 0)

    def test_vendor_version_and_newer_minor(self):
        result = self.check_version("15.20 (Ubuntu 15.20-1.pgdg24.04+1)")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), "15 15.10")

    def test_archive_major_must_match(self):
        result = self.check_version(
            "19.0", {"postgresql_major": 18, "architecture": "arm64"}
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Archive targets PG18; server is PG19", result.stderr)

    def test_archive_platform_must_match(self):
        result = self.check_version(
            "18.7", {"postgresql_major": 18, "architecture": "unsupported"}
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("operating system/CPU", result.stderr)
        if platform.system() == "Linux":
            architecture = {"x86_64": "amd64", "aarch64": "arm64"}[platform.machine()]
            result = self.check_version(
                "18.7", {"postgresql_major": 18, "architecture": architecture}
            )
            self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
