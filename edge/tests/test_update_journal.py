"""更新途中死ジャーナル（記録・起動時回復・手動判断）実測。

合成サービスを実プロセスとして起動し、途中死状態（新版一式・
旧版一式・旧新混在・どちらでもない）を設置先へ作って、監督入口の
起動時回復が旧/新どちらか一方へ確定すること、どちらでもない
場合は設置ファイルへ触れず子も起動しないことを確認する。
鍵はテスト専用ダミーだけを使う。外部送信は一切しない。
"""
import hashlib
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

from edge.update import UpdateManager
from edge.update_apply import apply_package
from edge.update_apply import save_package
from edge.update_journal import (begin_update, classify_install,
                                 cleanup_stale_update_temps,
                                 journal_paths, pending_journal,
                                 read_journal, settle_journal,
                                 verify_snapshot)
from edge.update_package import build_package
from shared.signing import derive_public_key
from tools.update_distribution import (DistributionUpdater,
                                       LocalDirectorySource)
from tools.update_restart import ServiceProcess, recover_pending_update

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-update-seed").digest()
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
APP_V2_GOOD = APP_V1.replace('"1.0.0"', '"1.1.0"')
APP_V2_BAD = "import sys; sys.exit(3)\n"


class JournalCase(unittest.TestCase):
    def _setup(self, tmp: str, app_v2: str = APP_V2_GOOD):
        root = Path(tmp)
        (root / "app.py").write_text(APP_V1, encoding="utf-8")
        (root / "VERSION").write_text("1.0.0\n", encoding="utf-8")
        manifest, files = build_package(
            "1.1.0", {"app.py": app_v2.encode("utf-8")},
            private_key=PRIVATE_KEY, expires_at=NOW + 3600)
        journal = begin_update(
            str(root), from_version="1.0.0", to_version="1.1.0",
            tenant_id="tenant-canary", manifest=manifest, files=files)
        heartbeat = str(root / "heartbeat.json")
        service = ServiceProcess(
            [sys.executable, str(root / "app.py"), heartbeat],
            log=lambda _payload: None)
        return root, heartbeat, service, journal, manifest, files

    def _recover(self, root, heartbeat, service):
        return recover_pending_update(
            service, str(root), heartbeat_file=heartbeat,
            stop_timeout_seconds=5.0, log=lambda _payload: None)

    def _journal_phase(self, root) -> str:
        journal_path, _backup = journal_paths(str(root))
        return read_journal(journal_path)["phase"]


class TestJournalRecord(JournalCase):
    def test_begin_records_applying_and_snapshot_without_body(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, _hb, _svc, journal, _m, _f = self._setup(tmp)
            journal_path, backup_path = journal_paths(str(root))
            self.assertEqual(journal["phase"], "applying")
            self.assertEqual(journal["from_version"], "1.0.0")
            self.assertEqual(journal["to_version"], "1.1.0")
            self.assertEqual(verify_snapshot(backup_path, journal), "")
            self.assertEqual(
                classify_install(str(root), journal)["state"],
                "old_complete")
            self.assertIsNotNone(pending_journal(journal_path))
            text = journal_path.read_text(encoding="utf-8")
            # ジャーナルはhashだけを持ち、ファイル本文を含まない。
            self.assertNotIn("heartbeat", text)
            self.assertNotIn(APP_V1.splitlines()[1], text)

    def test_begin_refuses_to_overwrite_pending_journal(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, _hb, _svc, _j, manifest, files = self._setup(tmp)
            with self.assertRaises(Exception) as ctx:
                begin_update(
                    str(root), from_version="1.0.0",
                    to_version="1.1.0", tenant_id="tenant-canary",
                    manifest=manifest, files=files)
            self.assertEqual(ctx.exception.reason,
                             "journal_recovery_pending")


class TestStartupRecovery(JournalCase):
    def test_old_complete_confirms_old_and_starts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, heartbeat, service, _j, _m, _f = self._setup(tmp)
            try:
                result = self._recover(root, heartbeat, service)
                self.assertEqual(result["action"],
                                 "confirmed_old_recovered", result)
                self.assertTrue(result["healthy"], result)
                self.assertTrue(service.running)
                self.assertEqual(self._journal_phase(root),
                                 "confirmed_old_recovered")
            finally:
                service.stop(timeout_seconds=5.0)

    def test_new_complete_healthy_confirms_new(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, heartbeat, service, _j, _m, files = self._setup(tmp)
            (root / "app.py").write_bytes(files["app.py"])
            (root / "VERSION").write_text("1.1.0\n", encoding="utf-8")
            try:
                result = self._recover(root, heartbeat, service)
                self.assertEqual(result["action"],
                                 "confirmed_new_recovered", result)
                self.assertTrue(result["healthy"], result)
                self.assertFalse(result["files_touched"])
                beat = json.loads(
                    Path(heartbeat).read_text(encoding="utf-8"))
                self.assertEqual(beat["version"], "1.1.0")
                self.assertEqual(self._journal_phase(root),
                                 "confirmed_new_recovered")
            finally:
                service.stop(timeout_seconds=5.0)

    def test_new_complete_unhealthy_restores_old(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, heartbeat, service, _j, _m, files = self._setup(
                tmp, APP_V2_BAD)
            (root / "app.py").write_bytes(files["app.py"])
            (root / "VERSION").write_text("1.1.0\n", encoding="utf-8")
            try:
                result = self._recover(root, heartbeat, service)
                self.assertEqual(result["action"],
                                 "recovered_old_from_backup", result)
                self.assertTrue(result["healthy"], result)
                self.assertEqual(
                    (root / "app.py").read_text(encoding="utf-8"),
                    APP_V1)
                self.assertEqual(
                    (root / "VERSION").read_text(encoding="utf-8"),
                    "1.0.0\n")
                beat = json.loads(
                    Path(heartbeat).read_text(encoding="utf-8"))
                self.assertEqual(beat["version"], "1.0.0")
            finally:
                service.stop(timeout_seconds=5.0)

    def test_partial_mix_restores_old(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, heartbeat, service, journal, _m, files = \
                self._setup(tmp)
            # 置換途中死: ファイルは新版、VERSIONは旧版のまま。
            (root / "app.py").write_bytes(files["app.py"])
            self.assertEqual(
                classify_install(str(root), journal)["state"],
                "partial")
            try:
                result = self._recover(root, heartbeat, service)
                self.assertEqual(result["action"],
                                 "recovered_old_from_backup", result)
                self.assertTrue(result["healthy"], result)
                self.assertEqual(
                    (root / "app.py").read_text(encoding="utf-8"),
                    APP_V1)
                self.assertEqual(self._journal_phase(root),
                                 "recovered_old_from_backup")
            finally:
                service.stop(timeout_seconds=5.0)

    def test_file_neither_is_manual_and_untouched(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, heartbeat, service, _j, _m, _f = self._setup(tmp)
            (root / "app.py").write_text("tampered\n",
                                         encoding="utf-8")
            result = self._recover(root, heartbeat, service)
            self.assertEqual(result["action"], "manual_required",
                             result)
            self.assertEqual(result["reason"], "file_neither:app.py")
            self.assertFalse(result["child_started"])
            self.assertFalse(result["files_touched"])
            self.assertFalse(service.running)
            self.assertEqual(
                (root / "app.py").read_text(encoding="utf-8"),
                "tampered\n")
            self.assertEqual(self._journal_phase(root),
                             "manual_required")
            # 再起動しても再判定され、手動判断のまま止まる。
            again = self._recover(root, heartbeat, service)
            self.assertEqual(again["action"], "manual_required")

    def test_version_neither_is_manual_and_untouched(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, heartbeat, service, _j, _m, _f = self._setup(tmp)
            (root / "VERSION").write_text("9.9.9\n", encoding="utf-8")
            result = self._recover(root, heartbeat, service)
            self.assertEqual(result["action"], "manual_required",
                             result)
            self.assertEqual(result["reason"], "version_neither")
            self.assertFalse(service.running)
            self.assertEqual(
                (root / "app.py").read_text(encoding="utf-8"), APP_V1)

    def test_corrupt_snapshot_partial_is_manual_and_untouched(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, heartbeat, service, _j, _m, files = self._setup(tmp)
            (root / "app.py").write_bytes(files["app.py"])
            _jp, backup_path = journal_paths(str(root))
            (backup_path / "files" / "app.py").write_text(
                "corrupt\n", encoding="utf-8")
            result = self._recover(root, heartbeat, service)
            self.assertEqual(result["action"], "manual_required",
                             result)
            self.assertTrue(
                result["reason"].startswith("snapshot_"), result)
            self.assertFalse(service.running)
            self.assertEqual((root / "app.py").read_bytes(),
                             files["app.py"])

    def test_corrupt_journal_is_manual_and_untouched(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "app.py").write_text(APP_V1, encoding="utf-8")
            (root / "VERSION").write_text("1.0.0\n", encoding="utf-8")
            journal_path, _bp = journal_paths(str(root))
            journal_path.write_text("{broken", encoding="utf-8")
            heartbeat = str(root / "heartbeat.json")
            service = ServiceProcess(
                [sys.executable, str(root / "app.py"), heartbeat],
                log=lambda _payload: None)
            result = self._recover(root, heartbeat, service)
            self.assertEqual(result["action"], "manual_required",
                             result)
            self.assertEqual(result["reason"], "journal_unreadable")
            self.assertFalse(service.running)
            self.assertEqual(
                (root / "app.py").read_text(encoding="utf-8"), APP_V1)

    def test_no_journal_and_settled_journal_are_noop(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "app.py").write_text(APP_V1, encoding="utf-8")
            (root / "VERSION").write_text("1.0.0\n", encoding="utf-8")
            heartbeat = str(root / "heartbeat.json")
            service = ServiceProcess(
                [sys.executable, str(root / "app.py"), heartbeat],
                log=lambda _payload: None)
            result = self._recover(root, heartbeat, service)
            self.assertEqual(result["action"], "noop_no_journal")
            self.assertFalse(service.running)
        with tempfile.TemporaryDirectory() as tmp:
            root, heartbeat, service, _j, _m, files = self._setup(tmp)
            (root / "app.py").write_bytes(files["app.py"])
            (root / "VERSION").write_text("1.1.0\n", encoding="utf-8")
            try:
                self._recover(root, heartbeat, service)
                service.stop(timeout_seconds=5.0)
                again = self._recover(root, heartbeat, service)
                self.assertEqual(again["action"],
                                 "noop_journal_settled")
                self.assertEqual(again["version"], "1.1.0")
                self.assertFalse(service.running)
            finally:
                service.stop(timeout_seconds=5.0)


class TestApplyPackageJournal(JournalCase):
    def _apply(self, root, manifest, files, healthy=True):
        manager = UpdateManager("1.0.0", PUBLIC_KEY)
        return apply_package(
            str(root), tenant_id="tenant-canary",
            canary_tenants=["tenant-canary"], manifest=manifest,
            files=files, manager=manager, now=NOW,
            health_check=lambda: healthy)

    def test_applied_settles_confirmed_new(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "app.py").write_text(APP_V1, encoding="utf-8")
            (root / "VERSION").write_text("1.0.0\n", encoding="utf-8")
            manifest, files = build_package(
                "1.1.0", {"app.py": APP_V2_GOOD.encode("utf-8")},
                private_key=PRIVATE_KEY, expires_at=NOW + 3600)
            result = self._apply(root, manifest, files)
            self.assertEqual(result["action"], "applied", result)
            self.assertEqual(result["journal_phase"], "confirmed_new")
            self.assertEqual(self._journal_phase(root),
                             "confirmed_new")

    def test_health_failure_settles_rolled_back_old(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "app.py").write_text(APP_V1, encoding="utf-8")
            (root / "VERSION").write_text("1.0.0\n", encoding="utf-8")
            manifest, files = build_package(
                "1.1.0", {"app.py": APP_V2_BAD.encode("utf-8")},
                private_key=PRIVATE_KEY, expires_at=NOW + 3600)
            result = self._apply(root, manifest, files, healthy=False)
            self.assertEqual(result["action"], "rollback", result)
            self.assertEqual(result["journal_phase"],
                             "rolled_back_old")
            self.assertEqual(
                (root / "app.py").read_text(encoding="utf-8"), APP_V1)

    def test_pending_journal_refuses_apply_untouched(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, _hb, _svc, _j, manifest, files = self._setup(tmp)
            result = self._apply(root, manifest, files)
            self.assertEqual(result["action"], "refused", result)
            self.assertEqual(result["reason"],
                             "journal_recovery_pending")
            self.assertEqual(
                (root / "app.py").read_text(encoding="utf-8"), APP_V1)
            self.assertEqual(
                (root / "VERSION").read_text(encoding="utf-8"),
                "1.0.0\n")

    def test_reserved_package_path_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "app.py").write_text(APP_V1, encoding="utf-8")
            (root / "VERSION").write_text("1.0.0\n", encoding="utf-8")
            manifest, files = build_package(
                "1.1.0", {".update-journal.json": b"{}\n"},
                private_key=PRIVATE_KEY, expires_at=NOW + 3600)
            result = self._apply(root, manifest, files)
            self.assertEqual(result["action"], "refused", result)
            self.assertTrue(
                result["reason"].startswith(
                    "reserved_package_path:"), result)



class TestSettledOldJournalBlocksReattempt(JournalCase):
    """回復・ロールバックで旧版確定した版+署名は、監督再起動後の
    配布pollでも再適用しない（health失敗版の再起動ループ防止）。"""

    def test_poll_returns_already_attempted_from_journal(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, _hb, service, journal, manifest, files =                 self._setup(tmp)
            journal_path, _bp = journal_paths(str(root))
            settle_journal(journal_path, journal,
                           "recovered_old_from_backup",
                           outcome="health_ok")
            source = root / "source"
            save_package(str(source / "1.1.0"), manifest, files)
            updater = DistributionUpdater(
                service, str(root),
                source=LocalDirectorySource(str(source)),
                staging_dir=str(root / "staging"),
                tenant_id="tenant-canary",
                canary_tenants=["tenant-canary"],
                verify_public_key=PUBLIC_KEY,
                log=lambda _payload: None)
            result = updater.poll_once(now=NOW)
            self.assertEqual(result["action"], "already_attempted",
                             result)
            self.assertEqual(result["reason"], "journal_settled_old")
            self.assertFalse(result["child_touched"])
            self.assertFalse(service.running)


class TestClassifyNeutralAndStaleTemps(JournalCase):
    """第322波: 未変更ファイルの中立扱いと一時ファイル残存掃除。"""

    def test_unchanged_files_do_not_force_partial(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "app.py").write_text(APP_V1, encoding="utf-8")
            (root / "same.py").write_bytes(b"# unchanged\n")
            (root / "VERSION").write_text("1.0.0\n", encoding="utf-8")
            manifest, files = build_package(
                "1.1.0",
                {"app.py": APP_V2_GOOD.encode("utf-8"),
                 "same.py": b"# unchanged\n"},
                private_key=PRIVATE_KEY, expires_at=NOW + 3600)
            journal = begin_update(
                str(root), from_version="1.0.0", to_version="1.1.0",
                tenant_id="tenant-canary", manifest=manifest,
                files=files)
            # 置換開始前に死んだ状態: 旧版一式として判定される。
            self.assertEqual(
                classify_install(str(root), journal)["state"],
                "old_complete")
            (root / "app.py").write_text(APP_V2_GOOD, encoding="utf-8")
            (root / "VERSION").write_text("1.1.0\n", encoding="utf-8")
            self.assertEqual(
                classify_install(str(root), journal)["state"],
                "new_complete")

    def test_cleanup_removes_only_stale_update_temps(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "sub").mkdir()
            (root / "sub" / "tmpabc.update").write_bytes(b"x")
            (root / "tmpdef.journal-tmp").write_bytes(b"x")
            (root / "keep.update").write_bytes(b"x")
            (root / "normal.py").write_bytes(b"x")
            journal = {"files": {"keep.update": {}}}
            removed = cleanup_stale_update_temps(str(root), journal)
            self.assertEqual(removed, 2)
            self.assertTrue((root / "keep.update").exists())
            self.assertTrue((root / "normal.py").exists())
            self.assertFalse((root / "sub" / "tmpabc.update").exists())


if __name__ == "__main__":
    unittest.main()
