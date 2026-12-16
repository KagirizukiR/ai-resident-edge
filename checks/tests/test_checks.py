"""外部送信検査とCI入口のテスト（公開ツリー用）。

Edge配布物検査は走査表を公開しないためcore repo側で実施する。
"""
from __future__ import annotations

import unittest
from pathlib import Path

from checks import egress_scan, run_all

ROOT = Path(__file__).resolve().parents[2]


class EgressScanTests(unittest.TestCase):
    def test_current_tree_is_clean(self):
        self.assertEqual(egress_scan.scan_tree(ROOT), [])

    def test_socket_import_outside_boundary_is_detected(self):
        violations = egress_scan.scan_source(
            "edge/guard.py", "import socket\n")
        self.assertEqual([v.kind for v in violations], ["network-import"])

    def test_bypass_is_detected_even_in_boundary(self):
        for source in ("import subprocess\n", "import importlib\n",
                       "eval('1')\n", "__import__('socket')\n",
                       "import os\nos.system('curl example')\n"):
            violations = egress_scan.scan_source("edge/egress.py", source)
            self.assertTrue(violations, source)
            self.assertTrue(
                all(v.kind.startswith("bypass") for v in violations), source)

    def test_allowlist_entries_have_reasons(self):
        for path, (_roots, reason) in egress_scan.ALLOWLIST.items():
            self.assertTrue(reason.strip(), path)


class RunAllTests(unittest.TestCase):
    def test_steps_cover_scans_and_suites(self):
        names = [name for name, _argv, _cwd in run_all.build_steps(ROOT)]
        self.assertEqual(names, ["egress-scan", "edge-tests", "checks-tests"])

    def test_ci_workflow_uses_same_entry_point(self):
        workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text(
            encoding="utf-8")
        self.assertIn("python3 -m checks.run_all", workflow)


if __name__ == "__main__":
    unittest.main()
