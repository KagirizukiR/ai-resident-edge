"""manual_required 回復運用入口・スナップショット保持管理実測。

合成サービスを実プロセスとして起動し、どちらでもない状態の
診断、選択・確認なしの無変更、旧版復旧選択、新版再適用選択、
手動判断継続、保持期間整理と必要スナップショットの削除拒否を
確認する。鍵はテスト専用ダミーだけを使う。外部送信はしない。
"""
import hashlib
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

from edge.manual_recovery import (ManualRecoveryError,
                                  cleanup_expired_snapshots, diagnose,
                                  execute_choice, snapshot_retention)
from edge.update_journal import (archive_dir_for, begin_update,
                                 journal_paths, read_journal,
                                 settle_journal)
from edge.update_package import build_package
from shared.signing import derive_public_key
from tools.update_restart import ServiceProcess

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-manual-recovery-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = time.time()

APP_V1 = '''\
import json, os, sys, time
heartbeat, version = sys.argv[1], "1.0.0"
while True:
    with open(heartbeat, "w", encoding="utf-8") as fh:
        json.dump({"pid": os.getpid(), "at": time.time(),
                   "version": version}, fh)
    time.sleep(0.1)
'''
APP_V2 = APP_V1.replace('"1.0.0"', '"1.1.0"')


class ManualCase(unittest.TestCase):
    def _setup(self, tmp: str):
        root = Path(tmp)
        (root / "app.py").write_text(APP_V1, encoding="utf-8")
        (root / "VERSION").write_text("1.0.0\n", encoding="utf-8")
        manifest, files = build_package(
            "1.1.0", {"app.py": APP_V2.encode("utf-8")},
            private_key=PRIVATE_KEY, expires_at=NOW + 3600)
        journal = begin_update(
            str(root), from_version="1.0.0", to_version="1.1.0",
            tenant_id="tenant-canary", manifest=manifest, files=files)
        # どちらでもない状態: app.py を旧・新どちらとも違う内容に
        # し、VERSION は新版へ進んだ途中死相当にする。
        (root / "app.py").write_text("# neither old nor new\n",
                                     encoding="utf-8")
        (root / "VERSION").write_text("1.1.0\n", encoding="utf-8")
        journal_path, _backup = journal_paths(str(root))
        settle_journal(journal_path, journal, "manual_required",
                       outcome="file_neither:app.py")
        heartbeat = str(root / "heartbeat.json")
        service = ServiceProcess(
            [sys.executable, str(root / "app.py"), heartbeat],
            log=lambda _payload: None)
        return root, heartbeat, service, manifest, files

    def _health(self, root, heartbeat, service):
        def probe() -> bool:
            service.start()
            try:
                return service.wait_healthy(heartbeat,
                                            timeout_seconds=15.0)
            finally:
                service.stop(timeout_seconds=5.0)
        return probe

    def _tree(self, root):
        return {str(p.relative_to(root)):
                hashlib.sha256(p.read_bytes()).hexdigest()
                for p in sorted(root.rglob("*")) if p.is_file()
                and "__pycache__" not in p.parts}

    def _phase(self, root):
        journal_path, _b = journal_paths(str(root))
        return read_journal(journal_path)["phase"]


class TestDiagnose(ManualCase):
    def test_diagnose_lists_mix_without_touching(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, _hb, _svc, _m, _f = self._setup(tmp)
            before = self._tree(root)
            result = diagnose(str(root))
            self.assertEqual(result["state"], "manual_required")
            states = {f["path"]: f["state"]
                      for f in result["files"]}
            self.assertEqual(states["app.py"], "neither")
            self.assertEqual(states["VERSION"], "new")
            self.assertEqual(result["counts"]["neither"], 1)
            self.assertTrue(result["snapshot"]["ok"])
            options = {o["choice"]: o for o in result["options"]}
            self.assertTrue(options["restore_old"]["available"])
            self.assertTrue(options["reapply_new"]["available"])
            self.assertTrue(options["continue_manual"]["available"])
            self.assertEqual(self._tree(root), before)


class TestChoiceGate(ManualCase):
    def test_no_confirmation_no_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, hb, svc, _m, _f = self._setup(tmp)
            before = self._tree(root)
            for kwargs in (
                    {"choice": "restore_old", "confirm": "",
                     "actor": "op", "reason": "r"},
                    {"choice": "restore_old",
                     "confirm": "reapply_new",
                     "actor": "op", "reason": "r"},
                    {"choice": "restore_old",
                     "confirm": "restore_old",
                     "actor": "", "reason": "r"},
                    {"choice": "restore_old",
                     "confirm": "restore_old",
                     "actor": "op", "reason": ""}):
                with self.assertRaises(ManualRecoveryError):
                    execute_choice(
                        str(root),
                        health_check=self._health(root, hb, svc),
                        **kwargs)
            self.assertEqual(self._tree(root), before)
            self.assertEqual(self._phase(root), "manual_required")

    def test_continue_manual_records_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, hb, svc, _m, _f = self._setup(tmp)
            before = self._tree(root)
            result = execute_choice(
                str(root), choice="continue_manual",
                confirm="continue_manual", actor="op",
                reason="調査継続",
                health_check=lambda: self.fail("health不要"))
            self.assertEqual(result["action"], "continue_manual")
            self.assertFalse(result["files_touched"])
            after = self._tree(root)
            changed = {k for k in set(before) | set(after)
                       if before.get(k) != after.get(k)}
            # 記録のみ: 回復ログと通知保留（第319波）だけが増える。
            self.assertEqual(
                changed,
                {".update-recovery-log.jsonl",
                 ".update-notification-pending.jsonl"})
            self.assertEqual(self._phase(root), "manual_required")


class TestRestoreOld(ManualCase):
    def test_restore_old_choice_health_and_record(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, hb, svc, _m, _f = self._setup(tmp)
            result = execute_choice(
                str(root), choice="restore_old",
                confirm="restore_old", actor="op",
                reason="旧版へ戻す",
                health_check=self._health(root, hb, svc))
            self.assertTrue(result["healthy"], result)
            self.assertEqual(result["journal_phase"],
                             "manual_recovered_old")
            self.assertEqual((root / "VERSION").read_text().strip(),
                             "1.0.0")
            self.assertEqual((root / "app.py").read_text(), APP_V1)
            log = (root / ".update-recovery-log.jsonl").read_text()
            self.assertIn("manual_recovery.intent", log)
            self.assertIn("manual_recovery.outcome", log)
            self.assertIn(result["intent_record_id"], log)

    def test_restore_old_health_failure_stays_manual(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, _hb, _svc, _m, _f = self._setup(tmp)
            result = execute_choice(
                str(root), choice="restore_old",
                confirm="restore_old", actor="op", reason="r",
                health_check=lambda: False)
            self.assertFalse(result["healthy"])
            self.assertEqual(result["journal_phase"],
                             "manual_required")
            self.assertEqual((root / "app.py").read_text(), APP_V1)


class TestReapplyNew(ManualCase):
    def test_reapply_new_choice_health_and_record(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, hb, svc, manifest, files = self._setup(tmp)
            result = execute_choice(
                str(root), choice="reapply_new",
                confirm="reapply_new", actor="op",
                reason="新版を再適用",
                health_check=self._health(root, hb, svc),
                manifest=manifest, files=files,
                verify_public_key=PUBLIC_KEY.hex()
                if isinstance(PUBLIC_KEY, (bytes, bytearray))
                else str(PUBLIC_KEY))
            self.assertTrue(result["healthy"], result)
            self.assertEqual(result["journal_phase"],
                             "manual_recovered_new")
            self.assertEqual((root / "VERSION").read_text().strip(),
                             "1.1.0")
            self.assertEqual((root / "app.py").read_text(), APP_V2)

    def test_reapply_rejects_different_package_untouched(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, hb, svc, _m, _f = self._setup(tmp)
            before = self._tree(root)
            other_manifest, other_files = build_package(
                "1.1.0", {"app.py": b"# other\n"},
                private_key=PRIVATE_KEY, expires_at=NOW + 3600)
            with self.assertRaises(ManualRecoveryError) as ctx:
                execute_choice(
                    str(root), choice="reapply_new",
                    confirm="reapply_new", actor="op", reason="r",
                    health_check=self._health(root, hb, svc),
                    manifest=other_manifest, files=other_files,
                    verify_public_key=PUBLIC_KEY.hex()
                    if isinstance(PUBLIC_KEY, (bytes, bytearray))
                    else str(PUBLIC_KEY))
            self.assertEqual(ctx.exception.reason,
                             "reapply_signature_mismatch")
            self.assertEqual(self._tree(root), before)

    def test_reapply_health_failure_rolls_back_old(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, _hb, _svc, manifest, files = self._setup(tmp)
            probes = iter([False, True])
            result = execute_choice(
                str(root), choice="reapply_new",
                confirm="reapply_new", actor="op", reason="r",
                health_check=lambda: next(probes),
                manifest=manifest, files=files,
                verify_public_key=PUBLIC_KEY.hex()
                if isinstance(PUBLIC_KEY, (bytes, bytearray))
                else str(PUBLIC_KEY))
            self.assertEqual(result["action"],
                             "reapply_new_rolled_back")
            self.assertTrue(result["healthy"])
            self.assertEqual(result["journal_phase"],
                             "manual_recovered_old")
            self.assertEqual((root / "app.py").read_text(), APP_V1)


class TestRetention(ManualCase):
    def _archive_generation(self, root, name, settled_at,
                            phase="confirmed_new"):
        _jp, backup = journal_paths(str(root))
        gen = archive_dir_for(backup) / name
        (gen / "files").mkdir(parents=True)
        (gen / "snapshot.json").write_text(json.dumps(
            {"schema": "update-journal/1", "files": {}}))
        (gen / "generation.json").write_text(json.dumps({
            "schema": "update-journal/1", "phase": phase,
            "from_version": "0.9.0", "to_version": "1.0.0",
            "settled_at": settled_at, "archived_at": settled_at,
            "files": {}}))
        return gen

    def test_current_manual_snapshot_refused_and_expired_cleaned(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, _hb, _svc, _m, _f = self._setup(tmp)
            expired = self._archive_generation(
                root, "old-gen", NOW - 40 * 86400)
            recent = self._archive_generation(
                root, "recent-gen", NOW - 5 * 86400)
            report = snapshot_retention(str(root), now=NOW)
            self.assertEqual(report["retention_days"], 30.0)
            by_kind = {e["kind"]: e for e in report["snapshots"]
                       if e["kind"] == "current"}
            self.assertFalse(by_kind["current"]["deletable"])
            self.assertEqual(by_kind["current"]["refusal"],
                             "current_recovery_material")
            self.assertEqual(report["deletable"], [str(expired)])
            # 確認なしでは消えない。
            with self.assertRaises(ManualRecoveryError):
                cleanup_expired_snapshots(
                    str(root), confirm="", actor="op", reason="r",
                    now=NOW)
            self.assertTrue(expired.exists())
            result = cleanup_expired_snapshots(
                str(root), confirm="cleanup_expired", actor="op",
                reason="保持期間超過整理", now=NOW)
            self.assertEqual(result["deleted"], [str(expired)])
            self.assertFalse(expired.exists())
            self.assertTrue(recent.exists())
            _jp, backup = journal_paths(str(root))
            self.assertTrue(backup.exists())
            log = (root / ".update-recovery-log.jsonl").read_text()
            self.assertIn("snapshot_cleanup.intent", log)
            self.assertIn("snapshot_cleanup.outcome", log)

    def test_latest_settled_snapshot_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, _hb, _svc, _m, _f = self._setup(tmp)
            journal_path, backup = journal_paths(str(root))
            journal = read_journal(journal_path)
            settle_journal(journal_path, journal, "confirmed_new",
                           outcome="applied")
            # 保持期間を過ぎても確定済み最新世代は消さない。
            report = snapshot_retention(
                str(root), now=NOW + 90 * 86400)
            current = next(e for e in report["snapshots"]
                           if e["kind"] == "current")
            self.assertFalse(current["deletable"])
            self.assertEqual(current["refusal"],
                             "latest_settled_snapshot")
            result = cleanup_expired_snapshots(
                str(root), confirm="cleanup_expired", actor="op",
                reason="r", now=NOW + 90 * 86400)
            self.assertEqual(result["deleted"], [])
            self.assertTrue(backup.exists())

    def test_begin_update_archives_previous_settled(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, _hb, _svc, manifest, files = self._setup(tmp)
            journal_path, backup = journal_paths(str(root))
            journal = read_journal(journal_path)
            settle_journal(journal_path, journal,
                           "manual_recovered_old", outcome="done")
            (root / "app.py").write_text(APP_V1, encoding="utf-8")
            (root / "VERSION").write_text("1.0.0\n",
                                          encoding="utf-8")
            begin_update(str(root), from_version="1.0.0",
                         to_version="1.1.0",
                         tenant_id="tenant-canary",
                         manifest=manifest, files=files)
            archive_root = archive_dir_for(backup)
            generations = [p for p in archive_root.iterdir()
                           if p.is_dir()]
            self.assertEqual(len(generations), 1)
            meta = json.loads((generations[0] / "generation.json")
                              .read_text())
            self.assertEqual(meta["phase"], "manual_recovered_old")
            self.assertTrue(backup.exists())


if __name__ == "__main__":
    unittest.main()
