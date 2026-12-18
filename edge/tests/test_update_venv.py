"""lock変更版venv再導入実行経路のテスト。第323波。

合成wheel（実zip形式）＋合成lockだけを使い、オフライン束から
staging venvを実際に構築してswapする。外部送信は一切しない
（pipは--no-index）。成功・health失敗ロールバック・構築失敗・
途中kill回復の前提（ensure_old/ensure_new冪等性）を確認する。
"""
import hashlib
import json
import subprocess
import sys
import tempfile
import time
import unittest
import zipfile
from pathlib import Path

from edge.update import UpdateManager
from edge.update_apply import apply_package
from edge.update_package import build_package
from edge.update_venv import (VenvError, ensure_new, ensure_old,
                              make_plan, plan_from_journal,
                              validate_current_venv, venv_state)
from shared.signing import derive_public_key

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-update-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = time.time()


def make_wheel(bundle: Path, name: str, version: str) -> str:
    house = bundle / "wheelhouse"
    house.mkdir(parents=True, exist_ok=True)
    dist = name.replace("-", "_")
    path = house / f"{dist}-{version}-py3-none-any.whl"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(f"{dist}/__init__.py",
                         f'VERSION = "{version}"\n')
        archive.writestr(
            f"{dist}-{version}.dist-info/METADATA",
            f"Metadata-Version: 2.1\nName: {name}\n"
            f"Version: {version}\n")
        archive.writestr(
            f"{dist}-{version}.dist-info/WHEEL",
            "Wheel-Version: 1.0\nGenerator: synthetic\n"
            "Root-Is-Purelib: true\nTag: py3-none-any\n")
        archive.writestr(f"{dist}-{version}.dist-info/RECORD", "")
    return hashlib.sha256(path.read_bytes()).hexdigest()


def lock_text(entries) -> bytes:
    lines = []
    for name, version, digest in entries:
        lines.append(f"{name}=={version} \\")
        lines.append(f"    --hash=sha256:{digest}")
    return ("\n".join(lines) + "\n").encode()


class VenvCase(unittest.TestCase):
    def _install(self, tmp: str):
        root = Path(tmp) / "install"
        root.mkdir(parents=True)
        (root / "VERSION").write_text("1.0.0\n", encoding="utf-8")
        (root / "app.py").write_bytes(b"# v1\n")
        (root / "data.txt").write_bytes(b"synthetic-data\n")
        old_digest = "a" * 64
        (root / "requirements-lock.txt").write_bytes(
            lock_text([("synthetic-a", "1.0", old_digest)]))
        venv_bin = root / ".venv" / "bin"
        venv_bin.mkdir(parents=True)
        (venv_bin / "python").symlink_to(sys.executable)
        (root / ".venv" / "old-marker.txt").write_text(
            "old-venv\n", encoding="utf-8")
        bundle = Path(tmp) / "deps"
        new_digest = make_wheel(bundle, "synthetic-a", "2.0")
        return root, bundle, new_digest

    def _package(self, new_digest: str):
        return build_package(
            "1.1.0",
            {"app.py": b"# v2\n",
             "requirements-lock.txt": lock_text(
                 [("synthetic-a", "2.0", new_digest)])},
            private_key=PRIVATE_KEY, expires_at=NOW + 3600)

    def _synthetic_version(self, root: Path) -> str:
        result = subprocess.run(
            [str(root / ".venv" / "bin" / "python"), "-c",
             "import synthetic_a; print(synthetic_a.VERSION)"],
            capture_output=True, text=True, timeout=60)
        return result.stdout.strip() if result.returncode == 0 else ""


def fake_runner(fail_install=False):
    """venv構築の高速な代替。実構築は成功系テストと隔離実測で通す。"""
    import os
    from types import SimpleNamespace

    def run(argv, capture_output, text, timeout, env):
        if argv[1:3] == ["-m", "venv"]:
            staging = Path(argv[3])
            (staging / "bin").mkdir(parents=True)
            (staging / "bin" / "python").symlink_to(sys.executable)
            (staging / "bin" / "pip").write_text("# fake\n")
            return SimpleNamespace(returncode=0, stdout="", stderr="")
        if "install" in argv and fail_install:
            return SimpleNamespace(
                returncode=1, stdout="",
                stderr="ERROR: synthetic wheel is invalid")
        return SimpleNamespace(returncode=0, stdout="", stderr="")
    return run


class TestReinstallExecution(VenvCase):
    def test_lock_change_reinstalls_venv_and_applies(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, bundle, digest = self._install(tmp)
            manifest, files = self._package(digest)
            seen = {}

            def health():
                seen["version"] = self._synthetic_version(root)
                seen["app"] = (root / "app.py").read_bytes()
                return seen["version"] == "2.0"

            result = apply_package(
                str(root), tenant_id="tenant-canary",
                canary_tenants=["tenant-canary"], manifest=manifest,
                files=files,
                manager=UpdateManager("1.0.0", PUBLIC_KEY), now=NOW,
                health_check=health, offline_deps_dir=str(bundle))
            self.assertEqual(result["action"], "applied", result)
            self.assertTrue(result["venv_reinstalled"])
            self.assertEqual(seen, {"version": "2.0",
                                    "app": b"# v2\n"})
            self.assertEqual(
                (root / "VERSION").read_text().strip(), "1.1.0")
            self.assertEqual(self._synthetic_version(root), "2.0")
            self.assertEqual((root / "data.txt").read_bytes(),
                             b"synthetic-data\n")
            # 確定後は旧venv・staging・markerが残らない。
            self.assertFalse((root / ".venv.update-prev").exists())
            self.assertFalse(
                (root / ".venv.update-staging").exists())
            self.assertFalse(
                (root / ".venv" / ".update-venv-marker.json")
                .exists())
            journal = json.loads(
                (root / ".update-journal.json").read_text())
            self.assertEqual(journal["phase"], "confirmed_new")
            self.assertEqual(journal["venv"]["state"],
                             "confirmed_new")

    def test_health_failure_rolls_back_files_and_venv(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, bundle, digest = self._install(tmp)
            manifest, files = self._package(digest)
            result = apply_package(
                str(root), tenant_id="tenant-canary",
                canary_tenants=["tenant-canary"], manifest=manifest,
                files=files,
                manager=UpdateManager("1.0.0", PUBLIC_KEY), now=NOW,
                health_check=lambda: False,
                offline_deps_dir=str(bundle),
                venv_runner=fake_runner())
            self.assertEqual(result["action"], "rollback", result)
            self.assertTrue(result["venv_rolled_back"])
            self.assertEqual(
                (root / "VERSION").read_text().strip(), "1.0.0")
            self.assertEqual((root / "app.py").read_bytes(),
                             b"# v1\n")
            self.assertTrue(
                (root / ".venv" / "old-marker.txt").is_file())
            self.assertEqual(self._synthetic_version(root), "")
            self.assertEqual((root / "data.txt").read_bytes(),
                             b"synthetic-data\n")
            self.assertFalse((root / ".venv.update-prev").exists())
            self.assertFalse(
                (root / ".venv.update-staging").exists())
            journal = json.loads(
                (root / ".update-journal.json").read_text())
            self.assertEqual(journal["phase"], "rolled_back_old")
            self.assertEqual(journal["venv"]["state"],
                             "rolled_back_old")

    def test_corrupt_wheel_build_failure_keeps_old_venv(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, bundle, _digest = self._install(tmp)
            # hashはlockと整合するがwheelとして壊れている実物。
            house = bundle / "wheelhouse"
            bad = house / "synthetic_a-2.0-py3-none-any.whl"
            bad.write_bytes(b"not-a-wheel")
            digest = hashlib.sha256(b"not-a-wheel").hexdigest()
            manifest, files = self._package(digest)
            result = apply_package(
                str(root), tenant_id="tenant-canary",
                canary_tenants=["tenant-canary"], manifest=manifest,
                files=files,
                manager=UpdateManager("1.0.0", PUBLIC_KEY), now=NOW,
                health_check=lambda: True,
                offline_deps_dir=str(bundle),
                venv_runner=fake_runner(fail_install=True))
            self.assertEqual(result["action"], "rollback", result)
            self.assertEqual(result["reason"],
                             "venv_pip_install_failed")
            self.assertTrue(result["venv_reinstall_failed"])
            self.assertEqual(
                (root / "VERSION").read_text().strip(), "1.0.0")
            self.assertEqual((root / "app.py").read_bytes(),
                             b"# v1\n")
            self.assertTrue(
                (root / ".venv" / "old-marker.txt").is_file())
            self.assertEqual((root / "data.txt").read_bytes(),
                             b"synthetic-data\n")
            self.assertFalse(
                (root / ".venv.update-staging").exists())

    def test_missing_venv_refused_before_touching_install(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, bundle, digest = self._install(tmp)
            import shutil
            shutil.rmtree(root / ".venv")
            manifest, files = self._package(digest)
            result = apply_package(
                str(root), tenant_id="tenant-canary",
                canary_tenants=["tenant-canary"], manifest=manifest,
                files=files,
                manager=UpdateManager("1.0.0", PUBLIC_KEY), now=NOW,
                health_check=lambda: True,
                offline_deps_dir=str(bundle))
            self.assertEqual(result["action"], "refused")
            self.assertEqual(result["reason"],
                             "lock_changed_venv_missing")
            self.assertEqual((root / "app.py").read_bytes(),
                             b"# v1\n")
            self.assertFalse(
                (root / ".update-journal.json").exists())


class TestRecoveryPrimitives(VenvCase):
    def _plan(self, root: Path):
        return make_plan(str(root), wheelhouse_dir="/nonexistent",
                         new_lock=b"synthetic-lock",
                         to_version="1.1.0", environ={})

    def _fake_new(self, plan, path: Path):
        path.mkdir(parents=True)
        (path / ".update-venv-marker.json").write_text(json.dumps({
            "to_version": plan.to_version,
            "new_lock_sha256": plan.new_lock_sha256}))

    def test_ensure_old_new_idempotent_across_kill_points(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, _bundle, _digest = self._install(tmp)
            plan = self._plan(root)
            validate_current_venv(plan)
            # staging構築途中死: staging残骸だけ掃除し旧venv維持。
            (root / ".venv.update-staging").mkdir()
            self.assertEqual(ensure_old(plan)["current"], "old")
            self.assertFalse(
                (root / ".venv.update-staging").exists())
            # swap途中死（.venv欠落・prev=旧・staging=新）→旧へ。
            self._fake_new(plan, root / ".venv.update-staging")
            (root / ".venv").rename(root / ".venv.update-prev")
            self.assertEqual(venv_state(plan)["current"], "absent")
            self.assertEqual(ensure_old(plan)["current"], "old")
            self.assertTrue(
                (root / ".venv" / "old-marker.txt").is_file())
            # swap完了後kill: 現行=新・prev=旧 → ensure_new冪等、
            # ensure_oldで旧へ戻せる。
            self._fake_new(plan, root / ".venv.update-staging")
            self.assertEqual(ensure_new(plan)["current"], "new")
            self.assertEqual(ensure_new(plan)["current"], "new")
            self.assertEqual(ensure_old(plan)["current"], "old")
            self.assertTrue(
                (root / ".venv" / "old-marker.txt").is_file())
            self.assertFalse((root / ".venv.update-prev").exists())

    def test_plan_from_journal_rejects_tampered_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            root, _bundle, _digest = self._install(tmp)
            plan = self._plan(root)
            journal = {"venv": plan.journal_record("swapped")}
            restored = plan_from_journal(journal)
            self.assertEqual(restored.venv_dir, plan.venv_dir)
            journal["venv"]["staging_dir"] = "/tmp/elsewhere"
            with self.assertRaises(VenvError):
                plan_from_journal(journal)
            self.assertIsNone(plan_from_journal({}))


if __name__ == "__main__":
    unittest.main()
