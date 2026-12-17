"""配布経路（取得→検証→カナリア適用→再起動）と systemd unit 切替の実測。

合成サービスを実プロセスとして起動し、ローカル配布ディレクトリ
から署名付きパッケージを取得して適用・再起動する全経路と、
改ざん・署名不一致・非カナリア・symlink・過大パッケージの拒否
（子プロセス無傷）を確認する。鍵はテスト専用ダミーだけを使う。
ネットワークは一切使わない。
"""
import hashlib
import json
import sys
import tempfile
import time
import unittest
from unittest import mock
from pathlib import Path

from edge.update_package import VERSION_MARKER, build_package, save_package
from shared.signing import derive_public_key, encode_key
from tools.update_distribution import (
    DistributionError, DistributionUpdater, LocalDirectorySource,
    updater_from_env)
from tools.update_restart import ServiceProcess

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-update-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
OTHER_PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-other-seed").digest()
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


class TestUpdateDistribution(unittest.TestCase):
    def _setup(self, tmp: str):
        root = Path(tmp)
        install = root / "install"
        install.mkdir()
        (install / "app.py").write_text(APP_V1, encoding="utf-8")
        (install / VERSION_MARKER).write_text("1.0.0\n", encoding="utf-8")
        heartbeat = str(root / "heartbeat.json")
        service = ServiceProcess(
            [sys.executable, str(install / "app.py"), heartbeat],
            log=lambda _payload: None)
        service.start()
        self.assertTrue(service.wait_healthy(heartbeat, 5.0))
        return root, install, heartbeat, service

    def _updater(self, root, install, heartbeat, service, source_dir,
                 tenant="tenant-canary", canary=("tenant-canary",),
                 public_key=PUBLIC_KEY, **source_kwargs):
        return DistributionUpdater(
            service, str(install),
            source=LocalDirectorySource(str(source_dir),
                                        **source_kwargs),
            staging_dir=str(root / "staging"), tenant_id=tenant,
            canary_tenants=list(canary), verify_public_key=public_key,
            heartbeat_file=heartbeat, health_timeout_seconds=5.0,
            stop_timeout_seconds=5.0, log=lambda _payload: None)

    def _publish(self, source_dir: Path, version="1.1.0",
                 app=APP_V2, private_key=PRIVATE_KEY,
                 expires_at=None):
        manifest, files = build_package(
            version, {"app.py": app.encode("utf-8")},
            private_key=private_key,
            expires_at=NOW + 3600 if expires_at is None else expires_at)
        save_package(str(source_dir), manifest, files)
        return manifest, files

    def _assert_child_untouched(self, service, pid, install):
        self.assertEqual(service.pid, pid)
        self.assertTrue(service.running)
        self.assertEqual((install / "app.py").read_text(encoding="utf-8"),
                         APP_V1)
        self.assertEqual(
            (install / VERSION_MARKER).read_text(encoding="utf-8"),
            "1.0.0\n")

    def test_fetch_verify_canary_apply_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, install, heartbeat, service = self._setup(tmp)
            try:
                old_pid = service.pid
                source = root / "source"
                # 版ごとの並びから最新版だけを選ぶ。
                self._publish(source / "1.0.5", version="1.0.5")
                self._publish(source / "1.1.0")
                updater = self._updater(root, install, heartbeat,
                                        service, source)
                result = updater.poll_once(now=NOW)
                self.assertEqual(result["action"], "applied", result)
                self.assertEqual(result["version"], "1.1.0")
                self.assertEqual(result["old_child_pid"], old_pid)
                self.assertNotEqual(result["new_child_pid"], old_pid)
                self.assertTrue(result["child_touched"])
                beat = json.loads(Path(heartbeat).read_text(
                    encoding="utf-8"))
                self.assertEqual(beat["pid"], result["new_child_pid"])
                self.assertEqual(beat["version"], "1.1.0")
                self.assertEqual(
                    (install / VERSION_MARKER).read_text(
                        encoding="utf-8"), "1.1.0\n")
                # staging に取得物の実物が残る。
                staged = Path(result["staged_dir"])
                self.assertTrue((staged / "manifest.json").is_file())
                self.assertEqual(
                    (staged / "files" / "app.py").read_text(
                        encoding="utf-8"), APP_V2)
                # 同じ配布元の再確認は up_to_date で子に触らない。
                new_pid = service.pid
                again = updater.poll_once(now=NOW)
                self.assertEqual(again["action"], "up_to_date", again)
                self.assertEqual(service.pid, new_pid)
            finally:
                service.stop(timeout_seconds=5.0)

    def test_tampered_file_refused_child_untouched(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, install, heartbeat, service = self._setup(tmp)
            try:
                pid = service.pid
                source = root / "source"
                self._publish(source)
                (source / "files" / "app.py").write_text(
                    APP_V2 + "# tampered\n", encoding="utf-8")
                updater = self._updater(root, install, heartbeat,
                                        service, source)
                result = updater.poll_once(now=NOW)
                self.assertEqual(result["action"], "refused", result)
                self.assertTrue(
                    result["reason"].startswith("hash_mismatch"),
                    result)
                self.assertFalse(result["child_touched"])
                self._assert_child_untouched(service, pid, install)
                # 同じ改ざんパッケージは再試行しない。
                again = updater.poll_once(now=NOW)
                self.assertEqual(again["action"], "already_attempted",
                                 again)
                self._assert_child_untouched(service, pid, install)
            finally:
                service.stop(timeout_seconds=5.0)

    def test_bad_signature_refused_child_untouched(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, install, heartbeat, service = self._setup(tmp)
            try:
                pid = service.pid
                source = root / "source"
                self._publish(source, private_key=OTHER_PRIVATE_KEY)
                updater = self._updater(root, install, heartbeat,
                                        service, source)
                result = updater.poll_once(now=NOW)
                self.assertEqual(result["action"], "refused", result)
                self.assertEqual(result["reason"], "bad_signature")
                self.assertFalse(result["child_touched"])
                self._assert_child_untouched(service, pid, install)
            finally:
                service.stop(timeout_seconds=5.0)

    def test_non_canary_refused_child_untouched(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, install, heartbeat, service = self._setup(tmp)
            try:
                pid = service.pid
                source = root / "source"
                self._publish(source)
                updater = self._updater(
                    root, install, heartbeat, service, source,
                    tenant="tenant-other")
                result = updater.poll_once(now=NOW)
                self.assertEqual(result["action"], "refused", result)
                self.assertEqual(result["reason"], "not_canary")
                self.assertFalse(result["child_touched"])
                self._assert_child_untouched(service, pid, install)
            finally:
                service.stop(timeout_seconds=5.0)

    def test_no_package_and_missing_source(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, install, heartbeat, service = self._setup(tmp)
            try:
                pid = service.pid
                for source in (root / "empty", root / "missing"):
                    source.mkdir(exist_ok=True)
                    updater = self._updater(root, install, heartbeat,
                                            service, source)
                    result = updater.poll_once(now=NOW)
                    self.assertEqual(result["action"], "no_package",
                                     result)
                    self.assertFalse(result["child_touched"])
                self._assert_child_untouched(service, pid, install)
            finally:
                service.stop(timeout_seconds=5.0)

    def test_symlink_and_oversize_rejected_at_fetch(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source"
            self._publish(source)
            target = source / "files" / "app.py"
            outside = root / "outside.py"
            outside.write_text(APP_V2, encoding="utf-8")
            target.unlink()
            target.symlink_to(outside)
            with self.assertRaises(DistributionError) as ctx:
                LocalDirectorySource(str(source)).fetch()
            self.assertTrue(
                ctx.exception.reason.startswith("symlink_in_package"),
                ctx.exception.reason)
            # 上限超過は取得段階で拒否する。
            source2 = root / "source2"
            self._publish(source2)
            with self.assertRaises(DistributionError) as ctx:
                LocalDirectorySource(str(source2),
                                     max_bytes=10).fetch()
            self.assertEqual(ctx.exception.reason, "package_too_large")

    def test_updater_from_env_switch(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, install, heartbeat, service = self._setup(tmp)
            try:
                # 配布元未設定 = 無効（監督のみ）。
                self.assertIsNone(updater_from_env(
                    service, str(install), environ={},
                    heartbeat_file=heartbeat,
                    log=lambda _payload: None))
                self.assertIsNone(updater_from_env(
                    service, str(install),
                    environ={"AI_RESIDENT_UPDATE_SOURCE_DIR": "  "},
                    heartbeat_file=heartbeat,
                    log=lambda _payload: None))
                # 配布元だけ設定して必須設定が欠ければ可視失敗。
                with self.assertRaises(ValueError):
                    updater_from_env(
                        service, str(install),
                        environ={"AI_RESIDENT_UPDATE_SOURCE_DIR":
                                 str(root / "source")},
                        heartbeat_file=heartbeat,
                        log=lambda _payload: None)
                # 全部揃えば env だけで配線できる。
                source = root / "source"
                self._publish(source)
                updater = updater_from_env(
                    service, str(install),
                    environ={
                        "AI_RESIDENT_UPDATE_SOURCE_DIR": str(source),
                        "AI_RESIDENT_UPDATE_STAGING_DIR":
                            str(root / "staging"),
                        "AI_RESIDENT_TENANT_ID": "tenant-canary",
                        "AI_RESIDENT_UPDATE_CANARY_TENANTS":
                            "tenant-canary,tenant-other",
                        "AI_RESIDENT_VERIFY_PUBLIC_KEY":
                            encode_key(PUBLIC_KEY),
                    },
                    heartbeat_file=heartbeat,
                    health_timeout_seconds=5.0,
                    stop_timeout_seconds=5.0,
                    log=lambda _payload: None)
                self.assertIsNotNone(updater)
                result = updater.poll_once(now=NOW)
                self.assertEqual(result["action"], "applied", result)
            finally:
                service.stop(timeout_seconds=5.0)


class TestApplyFailureKeepsSupervising(unittest.TestCase):
    """適用例外で監督を殺さない（B224: systemd再起動ループ防止）。"""

    def test_apply_exception_refused_and_no_retry(self):
        helper = TestUpdateDistribution()
        with tempfile.TemporaryDirectory() as tmp:
            root, install, heartbeat, service = helper._setup(tmp)
            try:
                source = root / "source"
                helper._publish(source)
                updater = helper._updater(
                    root, install, heartbeat, service, source)
                with mock.patch(
                        "tools.update_distribution"
                        ".apply_update_and_restart",
                        side_effect=PermissionError("read-only")):
                    result = updater.poll_once(now=NOW)
                self.assertEqual(result["action"], "refused", result)
                self.assertEqual(
                    result["reason"], "apply_failed:PermissionError")
                self.assertTrue(result["child_running"])
                self.assertTrue(service.running)
                # 同じ版+署名は再試行しない（子を止め続けない）。
                again = updater.poll_once(now=NOW)
                self.assertEqual(again["action"], "already_attempted")
                self.assertTrue(service.running)
            finally:
                service.stop(timeout_seconds=5.0)


class TestFetchFailureKeepsSupervising(unittest.TestCase):
    """配布元が読めなくても監督を殺さない（B224実測の回帰）。"""

    def test_fetch_permission_error_refused_child_untouched(self):
        helper = TestUpdateDistribution()
        with tempfile.TemporaryDirectory() as tmp:
            root, install, heartbeat, service = helper._setup(tmp)
            try:
                class UnreadableSource:
                    def fetch(self):
                        raise PermissionError("manifest unreadable")

                updater = DistributionUpdater(
                    service, str(install), source=UnreadableSource(),
                    staging_dir=str(root / "staging"),
                    tenant_id="tenant-canary",
                    canary_tenants=["tenant-canary"],
                    verify_public_key=PUBLIC_KEY,
                    heartbeat_file=heartbeat,
                    health_timeout_seconds=5.0,
                    stop_timeout_seconds=5.0,
                    log=lambda _payload: None)
                pid = service.pid
                result = updater.poll_once(now=NOW)
                self.assertEqual(result["action"], "refused", result)
                self.assertEqual(result["reason"],
                                 "fetch_failed:PermissionError")
                self.assertFalse(result["child_touched"])
                self.assertEqual(service.pid, pid)
                self.assertTrue(service.running)
            finally:
                service.stop(timeout_seconds=5.0)


class TestSystemdUnitSwitch(unittest.TestCase):
    """unit 雛形が監督入口経由起動へ切り替わり、env で無効化できる。"""

    ROOT = Path(__file__).resolve().parents[2]

    def test_unit_starts_via_supervisor(self):
        unit = (self.ROOT / "deploy" / "systemd"
                / "ai-resident-edge.service").read_text(
                    encoding="utf-8")
        exec_lines = [line for line in unit.splitlines()
                      if line.startswith("ExecStart=")]
        self.assertEqual(len(exec_lines), 1, unit)
        self.assertIn("-m tools.update_restart", exec_lines[0])
        self.assertIn("--install-dir /opt/ai-resident", exec_lines[0])
        self.assertIn("--heartbeat-file", exec_lines[0])
        # 直接起動は --check の ExecStartPre だけに残る。
        pre_lines = [line for line in unit.splitlines()
                     if line.startswith("ExecStartPre=")]
        self.assertEqual(len(pre_lines), 1, unit)
        self.assertIn("tools.run_service", pre_lines[0])
        self.assertIn("--check", pre_lines[0])
        # 更新適用先と staging 先が書込可能で、停止は監督入口経由。
        self.assertIn("ReadWritePaths=/opt/ai-resident", unit)
        self.assertIn("/var/lib/ai-resident", unit)
        self.assertIn("KillMode=mixed", unit)
        self.assertIn("EnvironmentFile=/etc/ai-resident/edge.env",
                      unit)
        # 依存は設置先venv（OS標準pythonへのpipは拒否される）。
        self.assertTrue(exec_lines[0].startswith(
            "ExecStart=/opt/ai-resident/.venv/bin/python "), unit)
        self.assertTrue(pre_lines[0].startswith(
            "ExecStartPre=/opt/ai-resident/.venv/bin/python "), unit)
        # 状態dirはsystemdが作り、未使用の/var/logは書込範囲外。
        self.assertIn("StateDirectory=ai-resident", unit)
        self.assertNotIn("/var/log/ai-resident", unit)
        # 即死ループは起動制限でfailedとして可視化する。
        self.assertIn("StartLimitBurst=", unit)
        self.assertIn("Restart=on-failure", unit)

    def test_env_example_has_distribution_switch(self):
        env = (self.ROOT / "deploy" / "env"
               / "edge.env.example").read_text(encoding="utf-8")
        for name in ("AI_RESIDENT_UPDATE_SOURCE_DIR",
                     "AI_RESIDENT_UPDATE_STAGING_DIR",
                     "AI_RESIDENT_TENANT_ID",
                     "AI_RESIDENT_UPDATE_CANARY_TENANTS",
                     "AI_RESIDENT_UPDATE_POLL_SECONDS",
                     "AI_RESIDENT_UPDATE_CURRENT_VERSION"):
            self.assertIn(name + "=", env)
        # 既定は無効（空）で、実値・秘密値は雛形に入れない。
        self.assertIn("\nAI_RESIDENT_UPDATE_SOURCE_DIR=\n", env)


if __name__ == "__main__":
    unittest.main()
