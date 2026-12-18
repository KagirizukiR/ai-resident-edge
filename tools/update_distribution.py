"""署名付き更新パッケージの配布経路（取得→検証→カナリア適用→再起動）。

責務: 配布元から更新パッケージを取得してローカル staging へ安全に
写し、検証・カナリア判定・実ファイル適用・子プロセス再起動を
既存の edge.update / edge.update_apply / tools.update_restart へ
委ねて一連で実行することだけを持つ。署名検証やファイル置換は
再実装しない。

取得元の接続点: DistributionSource プロトコル（fetch() が
(manifest, files) か None を返す）。本モジュールが実装するのは
ローカルディレクトリ取得（LocalDirectorySource）だけであり、
ネットワーク配布は行わない。将来ネットワーク取得を足す場合は、
このプロトコルを実装する取得元を設定で差し替える（単一egress
境界の内側に置くこと。ここへ直接ネットワーク能力を持ち込まない）。

ローカル配布ディレクトリの形式（edge.update_apply.save_package と
同じ）: 配布元自体が1パッケージ（manifest.json + files/）か、
配布元の直下に版ごとのパッケージディレクトリが並ぶ。後者では
manifest の version が最も新しいものを1つだけ選ぶ。選んだものが
改ざん・署名不一致なら拒否し、古い版へは落とさない（差し替え
攻撃で旧版へ巻き戻されないため）。

取得時の安全条件（検証前の入口で機械的に拒否する）:
- symlink は manifest・ファイル・パッケージディレクトリのいずれでも
  たどらない（配布元外への読み出しを防ぐ）。
- manifest の files に載っていないファイルは取得しない。
  載っているパスが絶対パス・親参照・VERSION マーカーなら拒否。
- ファイル数・合計バイト数に上限を置く（既定 4096 件 / 64MiB）。
- staging への書き込みは一時ディレクトリ経由で原子的に差し替える。
  取得・検証に失敗しても稼働中の子プロセスと設置ファイルには
  一切触らない。
"""
from __future__ import annotations

import json
import os
import shutil
import tempfile
import time
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Protocol

from edge.update import UpdateManager
from edge.update_apply import VERSION_MARKER, load_package, save_package
from edge.update_journal import journal_paths, read_journal
from tools.update_restart import (DEFAULT_HEALTH_TIMEOUT_SECONDS,
                                  ServiceProcess,
                                  apply_update_and_restart)

MAX_PACKAGE_FILES = 4096
MAX_PACKAGE_BYTES = 64 * 1024 * 1024
MAX_MANIFEST_BYTES = 1024 * 1024


class DistributionError(ValueError):
    """取得元の形式・安全条件違反。reason は機械判定用コード。"""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class DistributionSource(Protocol):
    """取得元の接続点。設定で差し替える対象はここだけ。"""

    def fetch(self) -> tuple[dict, dict[str, bytes]] | None:
        """最新パッケージ (manifest, files) を返す。無ければ None。

        形式・安全条件の違反は DistributionError で知らせる。
        署名・期限・版・ハッシュの検証は呼び出し側（UpdateManager）
        が行うため、ここでは行わない。
        """
        ...


def _version_key(version: str) -> tuple[int, ...]:
    parts = []
    for part in str(version).split("."):
        digits = "".join(ch for ch in part if ch.isdigit())
        parts.append(int(digits) if digits else 0)
    return tuple(parts)


def _safe_relpath(name: str) -> Path:
    rel = Path(str(name))
    if (not str(name) or rel.is_absolute()
            or ".." in rel.parts or str(rel) == "."
            or str(name) == VERSION_MARKER):
        raise DistributionError(f"unsafe_package_path:{name}")
    return rel


def _read_manifest(package_dir: Path) -> dict:
    manifest_path = package_dir / "manifest.json"
    if manifest_path.is_symlink() or not manifest_path.is_file():
        raise DistributionError("manifest_missing")
    if manifest_path.stat().st_size > MAX_MANIFEST_BYTES:
        raise DistributionError("manifest_too_large")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise DistributionError("manifest_unreadable") from exc
    if not isinstance(manifest, dict):
        raise DistributionError("manifest_not_object")
    files = manifest.get("files")
    if not isinstance(files, dict) or not files:
        raise DistributionError("manifest_files_missing")
    if not str(manifest.get("version", "")):
        raise DistributionError("manifest_version_missing")
    if not str(manifest.get("signature", "")):
        raise DistributionError("manifest_signature_missing")
    try:
        float(manifest.get("expires_at", 0))
    except (TypeError, ValueError) as exc:
        raise DistributionError("manifest_expires_invalid") from exc
    return manifest


def _read_package_files(package_dir: Path, manifest: dict,
                        *, max_files: int,
                        max_bytes: int) -> dict[str, bytes]:
    declared = manifest["files"]
    if len(declared) > max_files:
        raise DistributionError("too_many_files")
    files: dict[str, bytes] = {}
    total = 0
    for name in declared:
        rel = _safe_relpath(str(name))
        target = package_dir / "files" / rel
        # 経路途中の symlink もたどらない。
        cursor = package_dir / "files"
        for part in rel.parts:
            cursor = cursor / part
            if cursor.is_symlink():
                raise DistributionError(f"symlink_in_package:{name}")
        if not target.is_file():
            raise DistributionError(f"package_file_missing:{name}")
        size = target.stat().st_size
        total += size
        if total > max_bytes:
            raise DistributionError("package_too_large")
        files[str(name)] = target.read_bytes()
        if len(files[str(name)]) != size:
            raise DistributionError(f"package_file_changed:{name}")
    return files


class LocalDirectorySource:
    """ローカル配布ディレクトリから最新パッケージを取得する取得元。

    ネットワークは使わない。配布元へパッケージを置く手段（手動
    配置・別経路の同期等）は本モジュールの責務外であり、ここは
    置かれたものを安全に読むだけである。
    """

    def __init__(self, source_dir: str, *,
                 max_files: int = MAX_PACKAGE_FILES,
                 max_bytes: int = MAX_PACKAGE_BYTES) -> None:
        self.source_dir = Path(source_dir).expanduser()
        self.max_files = int(max_files)
        self.max_bytes = int(max_bytes)

    def _candidate_dirs(self) -> list[Path]:
        root = self.source_dir
        if root.is_symlink():
            raise DistributionError("source_is_symlink")
        if not root.is_dir():
            return []
        if (root / "manifest.json").is_file():
            return [root]
        candidates = []
        for child in sorted(root.iterdir()):
            if child.is_symlink():
                continue
            if child.is_dir() and (child / "manifest.json").is_file():
                candidates.append(child)
        return candidates

    def fetch(self) -> tuple[dict, dict[str, bytes]] | None:
        candidates = self._candidate_dirs()
        if not candidates:
            return None
        # 最新版を1つだけ選ぶ。壊れた manifest の候補は選定から
        # 外すが、最新版として選んだものの改ざん・署名不一致は
        # 検証側で拒否し、古い版へは落とさない。
        parsed: list[tuple[tuple[int, ...], Path, dict]] = []
        errors: list[str] = []
        for candidate in candidates:
            try:
                manifest = _read_manifest(candidate)
            except DistributionError as exc:
                errors.append(exc.reason)
                continue
            parsed.append((_version_key(manifest["version"]),
                           candidate, manifest))
        if not parsed:
            raise DistributionError(errors[0] if errors
                                    else "no_valid_package")
        parsed.sort(key=lambda item: item[0])
        _key, package_dir, manifest = parsed[-1]
        files = _read_package_files(
            package_dir, manifest,
            max_files=self.max_files, max_bytes=self.max_bytes)
        return manifest, files


def stage_package(staging_dir: str, manifest: dict,
                  files: dict[str, bytes]) -> str:
    """取得したパッケージを staging へ原子的に写し、読み戻して返す。

    staging は取得物の保管場所であり、適用は staging から読み戻した
    実物に対して行う（取得元が適用中に差し替わっても影響しない）。
    """
    root = Path(staging_dir).expanduser()
    root.parent.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(dir=str(root.parent),
                                 prefix=root.name + ".tmp-"))
    try:
        save_package(str(tmp), manifest, files)
        if root.is_symlink():
            raise DistributionError("staging_is_symlink")
        if root.exists():
            shutil.rmtree(root)
        os.replace(tmp, root)
    finally:
        if tmp.exists():
            shutil.rmtree(tmp, ignore_errors=True)
    return str(root)


def current_version_of(install_dir: str, fallback: str = "") -> str:
    """設置先 VERSION マーカーから現在版を読む。無ければ fallback。"""
    marker = Path(install_dir).expanduser() / VERSION_MARKER
    try:
        version = marker.read_text(encoding="utf-8").strip()
    except OSError:
        version = ""
    return version or str(fallback or "").strip()


class DistributionUpdater:
    """取得→staging→検証→カナリア適用→再起動を1回分実行する所有者。

    poll_once() は監督ループから周期的に呼ばれる想定。同じ
    パッケージ（version + signature）を二度試さないため、拒否
    された改ざんパッケージが置かれ続けても子プロセスへ触れず、
    ログも繰り返さない。新しい署名のパッケージが置かれれば試す。
    """

    def __init__(self, service: ServiceProcess, install_dir: str, *,
                 source: DistributionSource, staging_dir: str,
                 tenant_id: str, canary_tenants: Iterable[str],
                 verify_public_key: bytes | str,
                 current_version_fallback: str = "",
                 heartbeat_file: str = "",
                 health_timeout_seconds: float = DEFAULT_HEALTH_TIMEOUT_SECONDS,
                 stop_timeout_seconds: float = 10.0,
                 journal_file: str = "", backup_dir: str = "",
                 offline_deps_dir: str = "", log=None) -> None:
        self.service = service
        self.install_dir = install_dir
        self.source = source
        self.staging_dir = staging_dir
        self.tenant_id = tenant_id
        self.canary_tenants = [str(t) for t in canary_tenants]
        self._verify_public_key = verify_public_key
        self.current_version_fallback = current_version_fallback
        self.heartbeat_file = heartbeat_file
        self.health_timeout_seconds = health_timeout_seconds
        self.stop_timeout_seconds = stop_timeout_seconds
        self.journal_file = journal_file
        self.backup_dir = backup_dir
        self.offline_deps_dir = offline_deps_dir
        self._log = log or (lambda payload: print(
            json.dumps(payload, ensure_ascii=False), flush=True))
        self._attempted: set[tuple[str, str]] = set()

    def poll_once(self, now: float | None = None) -> dict:
        """配布元を1回確認し、新パッケージがあれば適用まで進める。

        action: applied / rollback / refused / no_package /
        up_to_date / already_attempted。refused 以下では子プロセス
        と設置ファイルに触らない（child_touched=False）。
        """
        now = time.time() if now is None else float(now)
        base = {"tenant_id": self.tenant_id,
                "child_pid": self.service.pid, "child_touched": False}
        try:
            fetched = self.source.fetch()
        except DistributionError as exc:
            result = {**base, "action": "refused", "reason": exc.reason}
            self._log({"event": "update_distribution.refused", **result})
            return result
        except (OSError, ValueError) as exc:
            # 配布元が読めない（配置権限不足等）・manifest破損で
            # 監督入口ごと落とすと、systemd再起動のたびに子を
            # 止め続ける。子に触らず可視失敗にし、直れば次周期で
            # そのまま取得できる（attemptedへ入れない）。
            result = {**base, "action": "refused",
                      "reason": f"fetch_failed:{type(exc).__name__}"}
            self._log({"event": "update_distribution.refused", **result})
            return result
        if fetched is None:
            return {**base, "action": "no_package"}
        manifest, files = fetched
        version = str(manifest.get("version", ""))
        attempt_key = (version, str(manifest.get("signature", "")))
        current = current_version_of(
            self.install_dir, self.current_version_fallback)
        if not current:
            result = {**base, "action": "refused",
                      "reason": "current_version_unknown",
                      "candidate_version": version}
            self._log({"event": "update_distribution.refused", **result})
            return result
        if _version_key(version) <= _version_key(current):
            return {**base, "action": "up_to_date", "version": current,
                    "candidate_version": version}
        if attempt_key in self._attempted:
            return {**base, "action": "already_attempted",
                    "candidate_version": version}
        # ジャーナルに「この版+署名はロールバック/途中死回復で
        # 旧版へ確定済み」と残っていれば、監督再起動後も同じ
        # パッケージを再適用しない（health失敗版の再起動ループ
        # 防止。プロセス内 attempted は再起動で消えるため）。
        journal_path, _backup = journal_paths(
            self.install_dir, self.journal_file, self.backup_dir)
        try:
            journal = read_journal(journal_path)
        except Exception:  # noqa: BLE001 - 読めないジャーナルは
            journal = None  # 起動時回復側が manual_required にする
        if (journal is not None
                and journal["phase"] in (
                    "rolled_back_old", "recovered_old_from_backup",
                    "confirmed_old_recovered",
                    "manual_recovered_old")
                and journal["to_version"] == version
                and journal.get("manifest_signature")
                == attempt_key[1]):
            return {**base, "action": "already_attempted",
                    "candidate_version": version,
                    "reason": "journal_settled_old"}
        self._attempted.add(attempt_key)
        try:
            staged_dir = stage_package(self.staging_dir, manifest, files)
            staged_manifest, staged_files = load_package(staged_dir)
        except (DistributionError, OSError, ValueError) as exc:
            reason = (exc.reason if isinstance(exc, DistributionError)
                      else f"staging_failed:{type(exc).__name__}")
            result = {**base, "action": "refused", "reason": reason,
                      "candidate_version": version}
            self._log({"event": "update_distribution.refused", **result})
            return result
        manager = UpdateManager(current, self._verify_public_key)
        try:
            result = apply_update_and_restart(
                self.service, self.install_dir, tenant_id=self.tenant_id,
                canary_tenants=self.canary_tenants,
                manifest=staged_manifest, files=staged_files,
                manager=manager, now=now,
                heartbeat_file=self.heartbeat_file,
                health_timeout_seconds=self.health_timeout_seconds,
                stop_timeout_seconds=self.stop_timeout_seconds,
                journal_file=self.journal_file,
                backup_dir=self.backup_dir,
                offline_deps_dir=self.offline_deps_dir)
        except Exception as exc:  # noqa: BLE001 - 監督を殺さない境界
            # 適用例外（設置先書込不可・ディスク不足等）で監督入口
            # ごと落とすと、systemd再起動のたびに同じ適用を再試行
            # して子を止め続ける再起動ループになる（attempted は
            # プロセス内だけ）。旧版子は apply_update_and_restart が
            # 再起動済みであり、ここでは可視失敗として記録して
            # 監督を継続する。同じ版+署名は再試行しない。
            result = {**base, "action": "refused",
                      "reason": f"apply_failed:{type(exc).__name__}",
                      "candidate_version": version,
                      "child_touched": True,
                      "child_running": self.service.running}
            self._log({"event": "update_distribution.refused",
                       **result})
            return result
        result = dict(result)
        result.setdefault("child_touched",
                          result["action"] in ("applied", "rollback"))
        result["candidate_version"] = version
        result["staged_dir"] = staged_dir
        self._log({"event": "update_distribution.result", **result})
        return result


def updater_from_env(service: ServiceProcess, install_dir: str, *,
                     environ: Mapping[str, str],
                     source_dir: str = "", staging_dir: str = "",
                     tenant_id: str = "",
                     canary_tenants: Iterable[str] = (),
                     current_version_fallback: str = "",
                     verify_public_key_env: str = "",
                     heartbeat_file: str = "",
                     health_timeout_seconds: float = DEFAULT_HEALTH_TIMEOUT_SECONDS,
                     stop_timeout_seconds: float = 10.0,
                     journal_file: str = "", backup_dir: str = "",
                     offline_deps_dir: str = "",
                     log=None) -> DistributionUpdater | None:
    """設定（引数優先・環境変数次点）から DistributionUpdater を作る。

    配布元が未設定（空）なら None を返し、監督入口は通常監督だけを
    行う。これが systemd unit の切替点であり、EnvironmentFile の
    AI_RESIDENT_UPDATE_SOURCE_DIR を空にするだけで配布経路を止め
    られる。配布元を設定したのに tenant・カナリア・検証公開鍵が
    欠ける場合は、黙って無効化せず ValueError で可視失敗にする。
    """
    def pick(value: str, env_name: str) -> str:
        return str(value or environ.get(env_name, "") or "").strip()

    source = pick(source_dir, "AI_RESIDENT_UPDATE_SOURCE_DIR")
    if not source:
        return None
    staging = pick(staging_dir, "AI_RESIDENT_UPDATE_STAGING_DIR") or str(
        Path(install_dir).expanduser().parent / "update-staging")
    tenant = pick(tenant_id, "AI_RESIDENT_TENANT_ID")
    canary = [str(t).strip() for t in canary_tenants if str(t).strip()]
    if not canary:
        canary = [t.strip() for t in str(
            environ.get("AI_RESIDENT_UPDATE_CANARY_TENANTS", "")
        ).split(",") if t.strip()]
    fallback = pick(current_version_fallback,
                    "AI_RESIDENT_UPDATE_CURRENT_VERSION")
    key_env = pick(verify_public_key_env,
                   "AI_RESIDENT_UPDATE_VERIFY_PUBLIC_KEY_ENV") \
        or "AI_RESIDENT_VERIFY_PUBLIC_KEY"
    public_key = str(environ.get(key_env, "") or "").strip()
    missing = [name for name, value in (
        ("tenant_id (AI_RESIDENT_TENANT_ID)", tenant),
        ("canary_tenants (AI_RESIDENT_UPDATE_CANARY_TENANTS)", canary),
        (f"verify public key env {key_env}", public_key),
    ) if not value]
    if missing:
        raise ValueError(
            "update distribution is configured but missing: "
            + ", ".join(missing))
    return DistributionUpdater(
        service, install_dir, source=LocalDirectorySource(source),
        staging_dir=staging, tenant_id=tenant, canary_tenants=canary,
        verify_public_key=public_key,
        current_version_fallback=fallback,
        heartbeat_file=heartbeat_file,
        health_timeout_seconds=health_timeout_seconds,
        stop_timeout_seconds=stop_timeout_seconds,
        journal_file=pick(journal_file,
                          "AI_RESIDENT_UPDATE_JOURNAL_FILE"),
        backup_dir=pick(backup_dir,
                        "AI_RESIDENT_UPDATE_BACKUP_DIR"),
        offline_deps_dir=pick(
            offline_deps_dir, "AI_RESIDENT_UPDATE_OFFLINE_DEPS_DIR"),
        log=log)


__all__ = [
    "DistributionError", "DistributionSource", "DistributionUpdater",
    "LocalDirectorySource", "current_version_of", "stage_package",
    "updater_from_env",
]
