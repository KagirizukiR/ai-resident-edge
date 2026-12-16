"""edge.update: 署名付き更新パッケージの検証とロールバック判定。

責務: 更新manifestの署名・版・ファイルハッシュ・期限を検証し、
適用後のhealth判定でロールバックすべきかを決めるだけ。
実ファイルの置き換えと再起動は、呼び出し側の配布手順が行う。
所有state: 現在版、直前版、適用待ち版。
"""
from __future__ import annotations

import hashlib
import threading
from dataclasses import dataclass

from typing import Iterable

from shared.signing import normalize_public_keys, verify_payload


def _version_key(version: str) -> tuple[int, ...]:
    parts = []
    for part in str(version).split("."):
        digits = "".join(ch for ch in part if ch.isdigit())
        parts.append(int(digits) if digits else 0)
    return tuple(parts)


@dataclass(frozen=True)
class UpdateVerdict:
    ok: bool
    reason: str = ""


def manifest_payload(manifest: dict) -> dict:
    """署名対象。ファイル一覧はハッシュで固定する。"""
    files = manifest.get("files") or {}
    return {
        "version": str(manifest.get("version", "")),
        "expires_at_ms": int(round(float(manifest.get("expires_at", 0))
                                   * 1000)),
        "files_sha256": {
            str(name): str(digest) for name, digest in sorted(files.items())
        },
    }


class UpdateManager:
    def __init__(self, current_version: str,
                 verify_public_key: bytes | str
                 | Iterable[bytes | str]) -> None:
        self._current = current_version
        self._previous: str | None = None
        self._pending: str | None = None
        # 更新manifestの署名は配布側が秘密鍵で行い、Edgeは公開鍵で
        # 検証だけを行う。指示署名とは別鍵ペアの使用を推奨する。
        self._public_keys = normalize_public_keys(verify_public_key)
        self._lock = threading.Lock()

    @property
    def current_version(self) -> str:
        with self._lock:
            return self._current

    def verify_package(self, manifest: dict,
                       files: dict[str, bytes], now: float) -> UpdateVerdict:
        """署名・期限・版の新しさ・全ファイルのハッシュを検証する。"""
        if not verify_payload(manifest_payload(manifest),
                              str(manifest.get("signature", "")),
                              self._public_keys):
            return UpdateVerdict(False, "bad_signature")
        if now > float(manifest.get("expires_at", 0)):
            return UpdateVerdict(False, "expired")
        version = str(manifest.get("version", ""))
        with self._lock:
            current = self._current
        if _version_key(version) <= _version_key(current):
            return UpdateVerdict(False, "not_newer")
        declared = manifest.get("files") or {}
        if set(declared) != set(files):
            return UpdateVerdict(False, "file_set_mismatch")
        for name, digest in declared.items():
            actual = hashlib.sha256(files[name]).hexdigest()
            if actual != str(digest):
                return UpdateVerdict(False, f"hash_mismatch:{name}")
        return UpdateVerdict(True)

    def stage(self, manifest: dict, files: dict[str, bytes],
              now: float) -> UpdateVerdict:
        """検証を通った版だけを適用待ちにする（カナリアの入口）。"""
        verdict = self.verify_package(manifest, files, now)
        if verdict.ok:
            with self._lock:
                self._pending = str(manifest["version"])
        return verdict

    def confirm_applied(self, health_ok: bool) -> dict:
        """適用後のhealthで確定かロールバックかを判定する。

        healthが悪ければ現在版へ戻す判定を返し、版は進めない。
        """
        with self._lock:
            if self._pending is None:
                return {"action": "keep", "version": self._current,
                        "reason": "nothing_pending"}
            if not health_ok:
                pending, self._pending = self._pending, None
                return {"action": "rollback", "version": self._current,
                        "rejected_version": pending,
                        "reason": "health_check_failed"}
            self._previous, self._current = self._current, self._pending
            self._pending = None
            return {"action": "applied", "version": self._current,
                    "previous_version": self._previous}

    def rollback_decision(self, *, health_ok: bool,
                          consecutive_failures: int,
                          failure_threshold: int = 3) -> dict:
        """稼働中の劣化に対するロールバック判定。"""
        with self._lock:
            if health_ok and consecutive_failures < failure_threshold:
                return {"action": "keep", "version": self._current}
            if self._previous is None:
                return {"action": "keep", "version": self._current,
                        "reason": "no_previous_version"}
            return {"action": "rollback", "version": self._previous,
                    "from_version": self._current,
                    "reason": "health_check_failed" if not health_ok
                    else "failure_threshold"}
