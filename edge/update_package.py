"""edge.update_package: 配布側専用の署名付き更新パッケージ生成。

署名関数を持つため顧客VMへ配布しない（配布物検査と配置ツールの
部品範囲で機械的に拒否する）。顧客側の読込・適用・ロールバックは
edge.update_apply に分離してあり、そちらは公開鍵検証だけを行う。
読込・適用の名前は互換のためここから再輸出するが、配布対象の
入口（tools.update_restart / tools.update_distribution）は
edge.update_apply を直接 import する。
"""
from __future__ import annotations

import hashlib

from shared.signing import sign_payload

from .update import manifest_payload
from .update_apply import (VERSION_MARKER, _safe_relpath, apply_package,
                           load_package, save_package)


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



__all__ = ["VERSION_MARKER", "apply_package", "build_package",
           "load_package", "save_package"]
