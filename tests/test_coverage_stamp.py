"""Evidence reuse rejects stale source, report, DSO, and other fixture bytes."""

import os
import subprocess
import sys
import tempfile
import unittest
from importlib import import_module
from pathlib import Path

TOOLS = Path(__file__).resolve().parents[1] / "tools"
sys.path.insert(0, str(TOOLS))
coverage_stamp = import_module("coverage_stamp")


class CoverageStamp(unittest.TestCase):
    def test_exact_evidence_and_no_second_test_command(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for name in coverage_stamp.FILES:
                (root / name).write_bytes(b"fixed")
            (root / "src").mkdir()
            source_file = root / "src/lib.rs"
            source_file.write_bytes(b"source")
            fixtures = root / "fixtures"
            fixtures.mkdir()
            for name in coverage_stamp.FIXTURES:
                (fixtures / name).write_bytes(b"fixture")
            provider = fixtures / "existing-provider.so.1"
            provider.write_bytes(b"native peer provider")
            report = root / "rust.json"
            report.write_bytes(b"coverage")
            env = {
                **os.environ,
                "RPTADV_QUALITY_IMAGE": "image@sha256:retained",
                "RPT_ADVANCED_LIBDIR": str(fixtures),
            }

            def invoke(mode, *extra, image=None):
                return subprocess.run(
                    [
                        sys.executable,
                        str(TOOLS / "coverage_stamp.py"),
                        mode,
                        "toolchain",
                        str(report),
                        *(str(fixtures / name) for name in coverage_stamp.FIXTURES),
                        *extra,
                    ],
                    cwd=root,
                    env=env
                    if image is None
                    else {**env, "RPTADV_QUALITY_IMAGE": image},
                    capture_output=True,
                    check=False,
                )

            key = invoke("inputs").stdout.decode().strip()
            self.assertTrue(key)
            self.assertNotEqual(invoke("verify").returncode, 0)
            self.assertNotEqual(invoke("record", "different").returncode, 0)
            result = invoke("record", key)
            self.assertEqual(result.returncode, 0, result.stderr)
            result = invoke("verify")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(b"no test rerun", result.stdout)
            for path in [
                report,
                source_file,
                provider,
                *(fixtures / name for name in coverage_stamp.FIXTURES),
            ]:
                with self.subTest(path=path):
                    data = path.read_bytes()
                    path.write_bytes(b"changed")
                    rejected = invoke("verify")
                    self.assertNotEqual(rejected.returncode, 0)
                    self.assertIn(b"make coverage-generate", rejected.stderr)
                    path.write_bytes(data)
            self.assertNotEqual(invoke("verify", image="other").returncode, 0)


if __name__ == "__main__":
    unittest.main()
