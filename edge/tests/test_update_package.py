"""署名付き更新パッケージの生成・カナリア適用・ロールバック実測テスト。

鍵はテスト専用ダミー（seed固定）だけを使う。実鍵・実tenantは使わない。
"""
import hashlib
import tempfile
import unittest
from pathlib import Path

from edge.update import UpdateManager
from edge.update_package import (VERSION_MARKER, apply_package,
                                 build_package, load_package, save_package)
from shared.signing import derive_public_key

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-update-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_700_000_000.0


def _install(root: Path) -> None:
    (root / "app.py").write_bytes(b"print('v1')\n")
    (root / VERSION_MARKER).write_text("1.0.0\n", encoding="utf-8")


class TestUpdatePackage(unittest.TestCase):
    def _package(self):
        return build_package(
            "1.1.0",
            {"app.py": b"print('v2')\n", "lib/new.py": b"VALUE = 2\n"},
            private_key=PRIVATE_KEY, expires_at=NOW + 3600)

    def test_build_save_load_roundtrip(self):
        manifest, files = self._package()
        with tempfile.TemporaryDirectory() as tmp:
            save_package(tmp, manifest, files)
            loaded_manifest, loaded_files = load_package(tmp)
        self.assertEqual(loaded_manifest, manifest)
        self.assertEqual(loaded_files, files)
        manager = UpdateManager("1.0.0", PUBLIC_KEY)
        self.assertTrue(
            manager.verify_package(loaded_manifest, loaded_files, NOW).ok)

    def test_canary_apply_success(self):
        manifest, files = self._package()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _install(root)
            manager = UpdateManager("1.0.0", PUBLIC_KEY)
            result = apply_package(
                tmp, tenant_id="tenant-canary",
                canary_tenants=["tenant-canary"], manifest=manifest,
                files=files, manager=manager, now=NOW,
                health_check=lambda: True)
            self.assertEqual(result["action"], "applied", result)
            self.assertEqual(result["version"], "1.1.0")
            self.assertEqual(result["previous_version"], "1.0.0")
            self.assertEqual((root / "app.py").read_bytes(),
                             b"print('v2')\n")
            self.assertEqual((root / "lib" / "new.py").read_bytes(),
                             b"VALUE = 2\n")
            self.assertEqual(
                (root / VERSION_MARKER).read_text(encoding="utf-8"),
                "1.1.0\n")
            self.assertEqual(manager.current_version, "1.1.0")

    def test_non_canary_refused_without_touching_files(self):
        manifest, files = self._package()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _install(root)
            manager = UpdateManager("1.0.0", PUBLIC_KEY)
            result = apply_package(
                tmp, tenant_id="tenant-other",
                canary_tenants=["tenant-canary"], manifest=manifest,
                files=files, manager=manager, now=NOW,
                health_check=lambda: True)
            self.assertEqual(result["action"], "refused", result)
            self.assertEqual(result["reason"], "not_canary")
            self.assertEqual((root / "app.py").read_bytes(),
                             b"print('v1')\n")
            self.assertFalse((root / "lib" / "new.py").exists())
            self.assertEqual(manager.current_version, "1.0.0")

    def test_tampered_package_refused(self):
        manifest, files = self._package()
        tampered = dict(files, **{"app.py": b"print('evil')\n"})
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _install(root)
            manager = UpdateManager("1.0.0", PUBLIC_KEY)
            result = apply_package(
                tmp, tenant_id="tenant-canary",
                canary_tenants=["tenant-canary"], manifest=manifest,
                files=tampered, manager=manager, now=NOW,
                health_check=lambda: True)
            self.assertEqual(result["action"], "refused", result)
            self.assertEqual(result["reason"], "hash_mismatch:app.py")
            self.assertEqual((root / "app.py").read_bytes(),
                             b"print('v1')\n")

    def test_health_failure_rolls_back_files_and_version(self):
        manifest, files = self._package()
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            _install(root)
            manager = UpdateManager("1.0.0", PUBLIC_KEY)
            result = apply_package(
                tmp, tenant_id="tenant-canary",
                canary_tenants=["tenant-canary"], manifest=manifest,
                files=files, manager=manager, now=NOW,
                health_check=lambda: False)
            self.assertEqual(result["action"], "rollback", result)
            self.assertEqual(result["version"], "1.0.0")
            self.assertEqual(result["rejected_version"], "1.1.0")
            self.assertEqual((root / "app.py").read_bytes(),
                             b"print('v1')\n")
            self.assertFalse((root / "lib" / "new.py").exists())
            self.assertEqual(
                (root / VERSION_MARKER).read_text(encoding="utf-8"),
                "1.0.0\n")
            self.assertEqual(manager.current_version, "1.0.0")
            # ロールバック後、同じパッケージを再適用できる。
            retry = apply_package(
                tmp, tenant_id="tenant-canary",
                canary_tenants=["tenant-canary"], manifest=manifest,
                files=files, manager=manager, now=NOW,
                health_check=lambda: True)
            self.assertEqual(retry["action"], "applied", retry)

    def test_unsafe_path_rejected_at_build(self):
        with self.assertRaises(ValueError):
            build_package("../evil.py", {"../evil.py": b"x"},
                          private_key=PRIVATE_KEY, expires_at=NOW + 60)


class TestUpdateApplySplit(unittest.TestCase):
    """配布側（適用）と生成側（署名）の分離を固定する。"""

    def test_apply_module_has_no_signing(self):
        import edge.update_apply as apply_module
        source = Path(apply_module.__file__).read_text(encoding="utf-8")
        self.assertNotIn("sign_payload", source)
        self.assertNotIn("private_key", source)
        self.assertFalse(hasattr(apply_module, "build_package"))

    def test_supervisor_entries_import_apply_not_package(self):
        root = Path(__file__).resolve().parents[2]
        for rel in ("tools/update_restart.py",
                    "tools/update_distribution.py"):
            source = (root / rel).read_text(encoding="utf-8")
            self.assertIn("from edge.update_apply import", source, rel)
            self.assertNotIn("edge.update_package", source, rel)


if __name__ == "__main__":
    unittest.main()
