"""edge.update_package: 署名付き更新パッケージの生成・適用・ロールバック。

責務: 配布側でのパッケージ生成（manifest署名）と、Edge側での
カナリア限定適用・health失敗時の実ファイル復旧だけを持つ。
検証・版判定そのものは edge.update.UpdateManager に委ね、ここでは
再実装しない。秘密鍵は生成側の呼び出し元が注入し、本モジュールは
保存しない。Edge側の適用経路は公開鍵だけを受け取る。

適用手順（apply_package）:
1. tenantがカナリア集合に無ければ何も触らず拒否する。
2. UpdateManager.stage() で署名・期限・版・ハッシュを検証する。
3. 対象ファイルの現状（存在有無と内容）と版マーカーを退避する。
4. 新ファイルを一時ファイル経由で原子的に置き換える。
5. health_check() が偽・例外なら退避から完全復旧し、
   confirm_applied(False) のロールバック判定を返す。
6. healthが通れば confirm_applied(True) で版を確定する。
"""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
from collections.abc import Callable, Iterable
from pathlib import Path

from shared.signing import sign_payload

from .update import UpdateManager, manifest_payload

VERSION_MARKER = "VERSION"


def _safe_relpath(name: str) -> Path:
    """パッケージ内パスを検証する。絶対パス・親参照・空を拒否する。"""
    rel = Path(str(name))
    if (not str(name) or rel.is_absolute()
            or ".." in rel.parts or str(rel) == "."):
        raise ValueError(f"unsafe package path: {name!r}")
    return rel


def build_package(version: str, files: dict[str, bytes], *,
                  private_key: bytes | str,
                  expires_at: float) -> tuple[dict, dict[str, bytes]]:
    """配布側: ファイルハッシュ入りmanifestを作り秘密鍵で署名する。"""
    if not files:
        raise ValueError("package must contain at least one file")
    payload_files = {}
    for name, content in files.items():
        _safe_relpath(name)
        if name == VERSION_MARKER:
            raise ValueError(f"{VERSION_MARKER} is reserved for the marker")
        payload_files[str(name)] = bytes(content)
    manifest = {
        "version": str(version),
        "expires_at": float(expires_at),
        "files": {
            name: hashlib.sha256(content).hexdigest()
            for name, content in sorted(payload_files.items())
        },
    }
    manifest["signature"] = sign_payload(
        manifest_payload(manifest), private_key)
    return manifest, payload_files


def save_package(package_dir: str, manifest: dict,
                 files: dict[str, bytes]) -> str:
    """manifest.json と実ファイルをパッケージディレクトリへ書く。"""
    root = Path(package_dir).expanduser()
    root.mkdir(parents=True, exist_ok=True)
    for name, content in files.items():
        target = root / "files" / _safe_relpath(name)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(bytes(content))
    (root / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2,
                   sort_keys=True) + "\n", encoding="utf-8")
    return str(root)


def load_package(package_dir: str) -> tuple[dict, dict[str, bytes]]:
    """save_package() で書いたパッケージを読み戻す。"""
    root = Path(package_dir).expanduser()
    manifest = json.loads(
        (root / "manifest.json").read_text(encoding="utf-8"))
    files = {}
    for name in (manifest.get("files") or {}):
        files[str(name)] = (root / "files" / _safe_relpath(name)).read_bytes()
    return manifest, files


def _atomic_write(target: Path, content: bytes) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(target.parent), suffix=".update")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(content)
        os.replace(tmp, target)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def _snapshot(root: Path, names: Iterable[str]) -> dict[str, bytes | None]:
    snap: dict[str, bytes | None] = {}
    for name in names:
        target = root / _safe_relpath(name)
        snap[name] = target.read_bytes() if target.is_file() else None
    return snap


def _restore_snapshot(root: Path, snap: dict[str, bytes | None]) -> None:
    for name, content in snap.items():
        target = root / _safe_relpath(name)
        if content is None:
            if target.exists():
                target.unlink()
        else:
            _atomic_write(target, content)


def apply_package(install_dir: str, *, tenant_id: str,
                  canary_tenants: Iterable[str], manifest: dict,
                  files: dict[str, bytes],
                  manager: UpdateManager, now: float,
                  health_check: Callable[[], bool]) -> dict:
    """カナリアtenantへだけ署名付きパッケージを実適用する。

    戻り値 action: applied / rollback / refused。refusedとrollbackでは
    対象ファイルと版マーカーが適用前の状態へ完全に戻る（refusedでは
    最初から触らない）。
    """
    root = Path(install_dir).expanduser()
    if tenant_id not in set(canary_tenants):
        return {"action": "refused", "reason": "not_canary",
                "tenant_id": tenant_id,
                "version": manager.current_version}
    verdict = manager.stage(manifest, files, now)
    if not verdict.ok:
        return {"action": "refused", "reason": verdict.reason,
                "tenant_id": tenant_id,
                "version": manager.current_version}
    names = list(files) + [VERSION_MARKER]
    before = _snapshot(root, names)
    try:
        for name, content in files.items():
            _atomic_write(root / _safe_relpath(name), bytes(content))
        _atomic_write(root / VERSION_MARKER,
                      (str(manifest["version"]) + "\n").encode("utf-8"))
        try:
            healthy = bool(health_check())
        except Exception:  # health例外は失敗として復旧する
            healthy = False
    except Exception:
        _restore_snapshot(root, before)
        manager.confirm_applied(False)
        raise
    if not healthy:
        _restore_snapshot(root, before)
        decision = manager.confirm_applied(False)
        return {"action": "rollback", "tenant_id": tenant_id,
                "version": decision["version"],
                "rejected_version": decision.get("rejected_version"),
                "reason": decision.get("reason", "health_check_failed")}
    decision = manager.confirm_applied(True)
    return {"action": "applied", "tenant_id": tenant_id,
            "version": decision["version"],
            "previous_version": decision.get("previous_version")}


__all__ = ["VERSION_MARKER", "apply_package", "build_package",
           "load_package", "save_package"]
