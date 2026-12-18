"""lock変更版の判定入口（fail-closed）テスト。第322波。

合成lock・合成wheelだけを使い、外部送信は一切しない。
判定が設置ファイル・ジャーナルへ触れないこと、子停止前に
拒否されることは apply_package / apply_update_and_restart 経由でも
確認する。
"""
import hashlib
import tempfile
import time
import unittest
from pathlib import Path

from edge.update import UpdateManager
from edge.update_apply import apply_package
from edge.update_lock import (LockError, diff_locks, judge_lock_change,
                              parse_lock)
from edge.update_package import build_package
from shared.signing import derive_public_key
from tools.update_restart import ServiceProcess, apply_update_and_restart

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-update-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = time.time()


def lock_text(entries) -> bytes:
    lines = []
    for name, version, digest in entries:
        lines.append(f"{name}=={version} \\")
        lines.append(f"    --hash=sha256:{digest}")
    return ("\n".join(lines) + "\n").encode()


def wheel(bundle: Path, name: str, version: str,
          content: bytes) -> str:
    house = bundle / "wheelhouse"
    house.mkdir(parents=True, exist_ok=True)
    (house / f"{name.replace('-', '_')}-{version}-py3-none-any.whl"
     ).write_bytes(content)
    return hashlib.sha256(content).hexdigest()


class LockCase(unittest.TestCase):
    def _install(self, tmp: str, entries) -> Path:
        root = Path(tmp)
        root.mkdir(parents=True, exist_ok=True)
        (root / "VERSION").write_text("1.0.0\n", encoding="utf-8")
        (root / "requirements-lock.txt").write_bytes(lock_text(entries))
        return root


class TestParseAndDiff(LockCase):
    def test_parse_real_shape_with_marker_and_continuation(self):
        digest = "a" * 64
        parsed = parse_lock(
            f'# comment\ndemo-pkg==1.2.3 ; python_version >= "3.13" \\\n'
            f"    --hash=sha256:{digest} \\\n"
            f"    --hash=sha256:{'b' * 64}\n".encode())
        self.assertEqual(parsed["demo-pkg"]["version"], "1.2.3")
        self.assertEqual(len(parsed["demo-pkg"]["hashes"]), 2)
        self.assertIn("3.13", parsed["demo-pkg"]["marker"])

    def test_parse_rejects_unpinned_hashless_and_duplicate(self):
        for bad in (b"demo>=1.0\n", b"demo==1.0\n",
                    lock_text([("demo", "1.0", "a" * 64),
                               ("Demo", "1.0", "b" * 64)]),
                    b"", b"\xff\xfe"):
            with self.assertRaises(LockError):
                parse_lock(bad)

    def test_diff_added_removed_changed(self):
        old = parse_lock(lock_text([("a", "1", "a" * 64),
                                    ("b", "1", "b" * 64),
                                    ("c", "1", "c" * 64)]))
        new = parse_lock(lock_text([("a", "1", "a" * 64),
                                    ("b", "2", "d" * 64),
                                    ("d", "1", "e" * 64)]))
        self.assertEqual(diff_locks(old, new),
                         {"added": ["d"], "removed": ["c"],
                          "changed": ["b"]})


class TestJudge(LockCase):
    def test_identical_lock_is_unchanged_even_if_reordered(self):
        with tempfile.TemporaryDirectory() as tmp:
            entries = [("a-pkg", "1.0", "a" * 64),
                       ("b-pkg", "2.0", "b" * 64)]
            root = self._install(tmp, entries)
            verdict = judge_lock_change(
                str(root),
                {"requirements-lock.txt": lock_text(entries[::-1])},
                environ={})
            self.assertEqual(verdict["action"], "unchanged")
            self.assertFalse(verdict["venv_reinstall_required"])

    def test_changed_without_bundle_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = self._install(tmp, [("a-pkg", "1.0", "a" * 64)])
            verdict = judge_lock_change(
                str(root),
                {"requirements-lock.txt": lock_text(
                    [("a-pkg", "1.1", "b" * 64)])},
                environ={})
            self.assertEqual(verdict["action"], "refused")
            self.assertEqual(
                verdict["reason"],
                "lock_changed_offline_bundle_missing")
            self.assertEqual(verdict["diff"]["changed"], ["a-pkg"])
            self.assertFalse(verdict["offline_ready"])

    def test_changed_with_consistent_bundle_reinstall_required(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = self._install(Path(tmp) / "install",
                                 [("a-pkg", "1.0", "a" * 64)])
            bundle = Path(tmp) / "deps"
            digest = wheel(bundle, "a-pkg", "1.1", b"synthetic-wheel")
            verdict = judge_lock_change(
                str(root),
                {"requirements-lock.txt": lock_text(
                    [("a-pkg", "1.1", digest)])},
                offline_deps_dir=str(bundle), environ={})
            self.assertEqual(verdict["action"], "reinstall_required")
            self.assertEqual(
                verdict["reason"],
                "lock_changed_offline_venv_reinstall")
            self.assertTrue(
                verdict["wheelhouse_dir"].endswith("wheelhouse"))
            self.assertTrue(verdict["offline_ready"])
            self.assertTrue(verdict["venv_reinstall_required"])

    def test_missing_wheel_and_hash_mismatch_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = self._install(Path(tmp) / "install",
                                 [("a-pkg", "1.0", "a" * 64)])
            bundle = Path(tmp) / "deps"
            wheel(bundle, "a-pkg", "1.1", b"synthetic-wheel")
            files = {"requirements-lock.txt": lock_text(
                [("a-pkg", "1.1", "f" * 64)])}
            verdict = judge_lock_change(
                str(root), files, offline_deps_dir=str(bundle),
                environ={})
            self.assertEqual(
                verdict["reason"],
                "lock_changed_wheel_hash_mismatch:a-pkg")
            files = {"requirements-lock.txt": lock_text(
                [("a-pkg", "1.2", "f" * 64)])}
            verdict = judge_lock_change(
                str(root), files, offline_deps_dir=str(bundle),
                environ={})
            self.assertEqual(verdict["reason"],
                             "lock_changed_wheel_missing:a-pkg")

    def test_missing_or_unparseable_lock_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = self._install(tmp, [("a-pkg", "1.0", "a" * 64)])
            self.assertEqual(
                judge_lock_change(str(root), {}, environ={})["reason"],
                "lock_missing_in_package")
            self.assertTrue(judge_lock_change(
                str(root), {"requirements-lock.txt": b"a-pkg>=1\n"},
                environ={})["reason"].startswith("lock_unparseable_new"))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "requirements-lock.txt").write_bytes(b"broken\n")
            self.assertTrue(judge_lock_change(
                str(root),
                {"requirements-lock.txt": lock_text(
                    [("a-pkg", "1.0", "a" * 64)])},
                environ={})["reason"].startswith(
                    "lock_unparseable_current"))

    def test_no_lock_either_side_unchanged(self):
        with tempfile.TemporaryDirectory() as tmp:
            verdict = judge_lock_change(tmp, {"app.py": b"x"},
                                        environ={})
            self.assertEqual(verdict["action"], "unchanged")

    def test_env_bundle_dir_is_used(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = self._install(Path(tmp) / "install",
                                 [("a-pkg", "1.0", "a" * 64)])
            bundle = Path(tmp) / "deps"
            digest = wheel(bundle, "a-pkg", "1.1", b"synthetic-wheel")
            verdict = judge_lock_change(
                str(root),
                {"requirements-lock.txt": lock_text(
                    [("a-pkg", "1.1", digest)])},
                environ={
                    "AI_RESIDENT_UPDATE_OFFLINE_DEPS_DIR": str(bundle)})
            self.assertTrue(verdict["offline_ready"])


class TestApplyWiring(LockCase):
    def _package(self, lock_entries):
        return build_package(
            "1.1.0",
            {"app.py": b"# v2\n",
             "requirements-lock.txt": lock_text(lock_entries)},
            private_key=PRIVATE_KEY, expires_at=NOW + 3600)

    def test_apply_refuses_lock_change_without_touching_install(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = self._install(tmp, [("a-pkg", "1.0", "a" * 64)])
            (root / "app.py").write_bytes(b"# v1\n")
            manifest, files = self._package(
                [("a-pkg", "1.1", "b" * 64)])
            result = apply_package(
                str(root), tenant_id="tenant-canary",
                canary_tenants=["tenant-canary"], manifest=manifest,
                files=files,
                manager=UpdateManager("1.0.0", PUBLIC_KEY), now=NOW,
                health_check=lambda: True)
            self.assertEqual(result["action"], "refused")
            self.assertEqual(
                result["reason"],
                "lock_changed_offline_bundle_missing")
            self.assertEqual((root / "app.py").read_bytes(), b"# v1\n")
            self.assertEqual(
                (root / "VERSION").read_text().strip(), "1.0.0")
            self.assertFalse((root / ".update-journal.json").exists())

    def test_supervisor_refuses_before_stopping_child(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = self._install(tmp, [("a-pkg", "1.0", "a" * 64)])
            (root / "app.py").write_bytes(b"# v1\n")
            manifest, files = self._package(
                [("a-pkg", "1.1", "b" * 64)])
            service = ServiceProcess(
                ["python3", "-c", "import time; time.sleep(30)"],
                log=lambda _payload: None)
            service.start()
            try:
                pid = service.pid
                result = apply_update_and_restart(
                    service, str(root), tenant_id="tenant-canary",
                    canary_tenants=["tenant-canary"], manifest=manifest,
                    files=files,
                    manager=UpdateManager("1.0.0", PUBLIC_KEY), now=NOW)
                self.assertEqual(result["action"], "refused")
                self.assertFalse(result["child_touched"])
                self.assertTrue(service.running)
                self.assertEqual(service.pid, pid)
            finally:
                service.stop(timeout_seconds=5.0)


if __name__ == "__main__":
    unittest.main()
