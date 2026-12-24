"""データ引き渡し生成（レーンC第292波）のEdge側テスト。合成のみ。"""
import hashlib
import json
import stat
import tempfile
import unittest
from pathlib import Path

from edge.consent import ConsentStore
from edge.memory import MemoryStore
from tools.data_handover import build_data_handover, main

NOW = 1_800_000_000.0
DAY = 86400.0


class DataHandoverWave292Test(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        root = Path(self._tmp.name)
        self.edge_db = str(root / "edge.db")
        self.out = root / "handover"
        memory = MemoryStore(self.edge_db)
        memory.record("ch-1", "user-1", "合成メモリ", NOW - DAY)
        memory.close()
        consent = ConsentStore(self.edge_db)
        consent.grant("user-1", "voice_transcription", NOW - DAY)
        consent.close()

    def test_build_bundle_manifest_and_modes(self):
        manifest = build_data_handover(
            self.edge_db, str(self.out), tenant_id="tenant-synthetic",
            contract_ended_at=NOW, now=NOW)
        self.assertEqual(manifest["format"],
                         "ai-resident-data-handover/1")
        self.assertEqual(manifest["total_rows"], 2)
        self.assertEqual(
            manifest["deletion_schedule"]
            ["consent_and_core_audit_due_at"], NOW + 90 * DAY)
        data = self.out / "data.db"
        self.assertEqual(
            hashlib.sha256(data.read_bytes()).hexdigest(),
            manifest["files"][0]["sha256"])
        self.assertEqual(stat.S_IMODE(data.stat().st_mode), 0o600)
        self.assertEqual(
            stat.S_IMODE((self.out / "manifest.json").stat().st_mode),
            0o600)
        on_disk = json.loads(
            (self.out / "manifest.json").read_text(encoding="utf-8"))
        self.assertEqual(on_disk["tenant_id"], "tenant-synthetic")
        self.assertFalse(on_disk["secrets_included"])

    def test_refuses_missing_db_and_nonempty_out(self):
        with self.assertRaises(ValueError):
            build_data_handover(
                str(Path(self._tmp.name) / "missing.db"), str(self.out),
                tenant_id="tenant-synthetic", contract_ended_at=NOW)
        build_data_handover(
            self.edge_db, str(self.out), tenant_id="tenant-synthetic",
            contract_ended_at=NOW, now=NOW)
        with self.assertRaises(ValueError):
            build_data_handover(
                self.edge_db, str(self.out), tenant_id="tenant-synthetic",
                contract_ended_at=NOW, now=NOW)

    def test_cli(self):
        rc = main(["--edge-db", self.edge_db, "--out", str(self.out),
                   "--tenant", "tenant-synthetic",
                   "--contract-ended-at", repr(NOW)])
        self.assertEqual(rc, 0)
        self.assertTrue((self.out / "manifest.json").exists())


if __name__ == "__main__":
    unittest.main()
