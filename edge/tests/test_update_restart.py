"""更新適用後の実プロセス再起動（停止→適用→health→再起動/復旧）実測。

合成サービス（heartbeatを書いて常駐するだけ）を実プロセスとして
起動し、pid変化・exit code・heartbeat・ファイル内容で確認する。
鍵はテスト専用ダミーだけを使う。外部送信は一切しない。
"""
import hashlib
import inspect
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path

from edge.update import UpdateManager
from edge.update_package import VERSION_MARKER, build_package
from shared.signing import derive_public_key
from tools.update_distribution import (DistributionUpdater,
                                       updater_from_env)
from tools.update_restart import (DEFAULT_HEALTH_TIMEOUT_SECONDS,
                                  ServiceProcess,
                                  apply_update_and_restart,
                                  child_environ,
                                  supervisor_exit_code)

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


class TestUpdateRestart(unittest.TestCase):
    def _setup(self, tmp: str):
        root = Path(tmp)
        (root / "app.py").write_text(APP_V1, encoding="utf-8")
        (root / VERSION_MARKER).write_text("1.0.0\n", encoding="utf-8")
        heartbeat = str(root / "heartbeat.json")
        service = ServiceProcess(
            [sys.executable, str(root / "app.py"), heartbeat],
            log=lambda _payload: None)
        service.start()
        # health期限は本番既定（正本120秒）で検証する。短い固定
        # 期限は負荷下で遅い起動を誤判定しフレーク化する（C264）。
        self.assertTrue(service.wait_healthy(heartbeat))
        return root, heartbeat, service

    def _apply(self, root, heartbeat, service, app_v2: bytes,
               tenant="tenant-canary"):
        manifest, files = build_package(
            "1.1.0", {"app.py": app_v2}, private_key=PRIVATE_KEY,
            expires_at=NOW + 3600)
        manager = UpdateManager("1.0.0", PUBLIC_KEY)
        result = apply_update_and_restart(
            service, str(root), tenant_id=tenant,
            canary_tenants=["tenant-canary"], manifest=manifest,
            files=files, manager=manager, now=NOW,
            heartbeat_file=heartbeat,
            stop_timeout_seconds=5.0)
        return result, manager

    def _heartbeat(self, heartbeat: str) -> dict:
        return json.loads(Path(heartbeat).read_text(encoding="utf-8"))

    def test_applied_restarts_into_new_process(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, heartbeat, service = self._setup(tmp)
            try:
                old_pid = service.pid
                result, manager = self._apply(
                    root, heartbeat, service,
                    APP_V2_GOOD.encode("utf-8"))
                self.assertEqual(result["action"], "applied", result)
                self.assertEqual(result["old_child_pid"], old_pid)
                self.assertIsNotNone(result["old_child_exit_code"])
                self.assertNotEqual(result["new_child_pid"], old_pid)
                self.assertTrue(result["child_running"])
                self.assertTrue(service.running)
                beat = self._heartbeat(heartbeat)
                self.assertEqual(beat["pid"], result["new_child_pid"])
                self.assertEqual(beat["version"], "1.1.0")
                self.assertEqual(
                    (root / VERSION_MARKER).read_text(encoding="utf-8"),
                    "1.1.0\n")
                self.assertEqual(manager.current_version, "1.1.0")
            finally:
                exit_code = service.stop(timeout_seconds=5.0)
            self.assertIsNotNone(exit_code)
            self.assertFalse(service.running)

    def test_health_failure_rolls_back_and_restarts_old(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, heartbeat, service = self._setup(tmp)
            try:
                old_pid = service.pid
                result, manager = self._apply(
                    root, heartbeat, service,
                    APP_V2_BAD.encode("utf-8"))
                self.assertEqual(result["action"], "rollback", result)
                self.assertEqual(result["rejected_version"], "1.1.0")
                self.assertTrue(
                    result["old_version_restarted_healthy"], result)
                self.assertNotEqual(result["new_child_pid"], old_pid)
                self.assertTrue(service.running)
                beat = self._heartbeat(heartbeat)
                self.assertEqual(beat["pid"], result["new_child_pid"])
                self.assertEqual(beat["version"], "1.0.0")
                self.assertEqual(
                    (root / "app.py").read_text(encoding="utf-8"),
                    APP_V1)
                self.assertEqual(
                    (root / VERSION_MARKER).read_text(encoding="utf-8"),
                    "1.0.0\n")
                self.assertEqual(manager.current_version, "1.0.0")
            finally:
                service.stop(timeout_seconds=5.0)

    def test_non_canary_refused_without_touching_child(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, heartbeat, service = self._setup(tmp)
            try:
                old_pid = service.pid
                result, _manager = self._apply(
                    root, heartbeat, service,
                    APP_V2_GOOD.encode("utf-8"), tenant="tenant-other")
                self.assertEqual(result["action"], "refused", result)
                self.assertFalse(result["child_touched"])
                self.assertEqual(service.pid, old_pid)
                self.assertTrue(service.running)
                self.assertEqual(
                    (root / VERSION_MARKER).read_text(encoding="utf-8"),
                    "1.0.0\n")
            finally:
                service.stop(timeout_seconds=5.0)

    def test_bad_signature_refused_without_touching_child(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, heartbeat, service = self._setup(tmp)
            try:
                old_pid = service.pid
                manifest, files = build_package(
                    "1.1.0", {"app.py": APP_V2_GOOD.encode("utf-8")},
                    private_key=PRIVATE_KEY, expires_at=NOW + 3600)
                files = {"app.py": b"tampered\n"}
                manager = UpdateManager("1.0.0", PUBLIC_KEY)
                result = apply_update_and_restart(
                    service, str(root), tenant_id="tenant-canary",
                    canary_tenants=["tenant-canary"], manifest=manifest,
                    files=files, manager=manager, now=NOW,
                    heartbeat_file=heartbeat,
                    stop_timeout_seconds=5.0)
                self.assertEqual(result["action"], "refused", result)
                self.assertFalse(result["child_touched"])
                self.assertEqual(service.pid, old_pid)
                self.assertTrue(service.running)
            finally:
                service.stop(timeout_seconds=5.0)


class TestChildEnviron(unittest.TestCase):
    def test_relative_pythonpath_entries_are_absolutized(self):
        env = child_environ({"PYTHONPATH": os.pathsep.join(
            ["../ai-resident-shared", ".", "", "/abs/path"]),
            "OTHER": "kept"})
        entries = env["PYTHONPATH"].split(os.pathsep)
        self.assertTrue(all(os.path.isabs(e) for e in entries), entries)
        self.assertEqual(entries[1], str(Path.cwd().resolve()))
        self.assertEqual(entries[2], str(Path.cwd().resolve()))
        self.assertEqual(entries[3], "/abs/path")
        self.assertEqual(env["OTHER"], "kept")

    def test_unset_pythonpath_is_left_unset(self):
        self.assertNotIn("PYTHONPATH", child_environ({}))

    def test_relative_pythonpath_child_resolves_deps_from_other_cwd(self):
        # 監督cwd基準の相対PYTHONPATHで、子を別cwd（install_dir相当）
        # で起動しても依存が解決できること。継承・明示environの
        # 両経路でServiceProcess自身が絶対化して渡す。
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            work = root / "work"
            package = work / "deps" / "marker_pkg"
            package.mkdir(parents=True)
            (package / "__init__.py").write_text(
                "VALUE = 42\n", encoding="utf-8")
            install = root / "install"
            install.mkdir()
            argv = [sys.executable, "-c",
                    "import marker_pkg, sys; "
                    "sys.exit(0 if marker_pkg.VALUE == 42 else 9)"]
            old_cwd = os.getcwd()
            old_pythonpath = os.environ.get("PYTHONPATH")
            os.chdir(work)
            os.environ["PYTHONPATH"] = "deps"
            try:
                for label, kwargs in (
                        ("inherit", {}),
                        ("explicit",
                         {"environ": dict(os.environ)})):
                    with self.subTest(label=label):
                        service = ServiceProcess(
                            argv, cwd=str(install),
                            log=lambda _payload: None, **kwargs)
                        service.start()
                        deadline = time.time() + 5.0
                        while (service.running
                               and time.time() < deadline):
                            time.sleep(0.05)
                        self.assertEqual(
                            service.stop(timeout_seconds=5.0), 0)
            finally:
                os.chdir(old_cwd)
                if old_pythonpath is None:
                    os.environ.pop("PYTHONPATH", None)
                else:
                    os.environ["PYTHONPATH"] = old_pythonpath


class TestSupervisorExitCode(unittest.TestCase):
    """子の自発終了を監督入口の非0終了へ写す（B224実測の回帰）。

    子がSIGKILL等で死んでも監督入口が0で終わると systemd の
    Restart=on-failure が発火せず、無言で停止したままになる。
    """

    def test_mapping(self):
        self.assertEqual(supervisor_exit_code(None), 1)
        self.assertEqual(supervisor_exit_code(0), 1)
        self.assertEqual(supervisor_exit_code(3), 3)
        self.assertEqual(supervisor_exit_code(-9), 137)
        self.assertEqual(supervisor_exit_code(-15), 143)

    def test_reaped_exit_code_records_child_death(self):
        service = ServiceProcess(
            [sys.executable, "-c", "import sys; sys.exit(3)"],
            log=lambda _payload: None)
        service.start()
        deadline = time.time() + 5.0
        code = None
        while time.time() < deadline:
            code = service.reaped_exit_code()
            if code is not None:
                break
            time.sleep(0.05)
        self.assertEqual(code, 3)
        self.assertEqual(service.last_exit_code, 3)
        self.assertEqual(supervisor_exit_code(code), 3)


class TestHealthTimeoutDefault(unittest.TestCase):
    """health timeout既定120秒の回帰（B246実欠陥・B247是正）。

    冷間起動実測はheartbeatまで24.6〜31.9秒で、旧既定15秒では
    遅いVMで正常な署名付き更新がhealth失敗扱いでロールバックし
    already_attemptedで詰まった。コード既定とunit雛形の両方が
    120秒であることを固定する。30秒超の冷間起動で実際に
    appliedになることは実測スクリプトで確認済み（遅い実走を
    通常テストへ入れない）。
    """

    def test_code_defaults_are_120_seconds(self):
        self.assertEqual(DEFAULT_HEALTH_TIMEOUT_SECONDS, 120.0)
        # 実測上限31.9秒（子kill復帰38.0秒）より十分長いこと
        self.assertGreater(DEFAULT_HEALTH_TIMEOUT_SECONDS, 38.0)
        for fn in (apply_update_and_restart,
                   DistributionUpdater.__init__, updater_from_env):
            default = inspect.signature(fn).parameters[
                "health_timeout_seconds"].default
            self.assertEqual(default, 120.0, fn)

    def test_wait_healthy_default_is_canonical(self):
        # C266: wait_healthy単体の既定引数15秒が同型残存だった。
        # 本番呼び出しは全て明示期限のため実害は無かったが、既定で
        # 呼ぶ経路が増えた瞬間にC264と同型の誤判定になるため、
        # 正本参照であることを固定する。
        default = inspect.signature(
            ServiceProcess.wait_healthy).parameters[
                "timeout_seconds"].default
        self.assertEqual(default, DEFAULT_HEALTH_TIMEOUT_SECONDS)
        self.assertEqual(default, 120.0)

    def test_unit_template_and_docs_state_120_and_uninstall(self):
        root = Path(__file__).resolve().parents[2]
        unit = (root / "deploy/systemd/ai-resident-edge.service"
                ).read_text(encoding="utf-8")
        self.assertIn("--health-timeout-seconds 120", unit)
        install = (root / "deploy/docs/INSTALL.md").read_text(
            encoding="utf-8")
        self.assertIn("## アンインストール", install)
        self.assertIn("systemctl stop ai-resident-edge", install)
        self.assertIn("ディスク空き最低1.5GB／推奨2GB", install)
        self.assertNotIn("空き1GB以上", install.replace(
            "旧「空き1GB以上」では", ""))
        update = (root / "deploy/docs/UPDATE_ROLLBACK.md").read_text(
            encoding="utf-8")
        # 実配線に無い手作業手順（releases/currentリンク・
        # 配布物に無いテスト実行）を指示しない
        self.assertNotIn("releases/<", update)
        self.assertNotIn("unittest discover", update)
        self.assertNotIn("checks.run_all", update)
        self.assertIn("already_attempted", update)
        self.assertIn("大きい新しい版としてpublish", update)


if __name__ == "__main__":
    unittest.main()
