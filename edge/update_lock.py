"""edge.update_lock: 依存lock変更版の更新判定入口（fail-closed）。

署名付き更新パッケージの ``requirements-lock.txt`` が設置先の
現行lockと実質的に変わる場合、新版コードは現行venvの依存では
動かない可能性がある。本モジュールはその判定だけを所有し
（第322波で先行実装、第323波で実行経路を接続）、実行は
edge.update_venv（staging構築→swap→health→失敗時旧venv復旧）
が行う:

- lock同一（版・hash・markerの集合が一致。コメント・順序の
  差だけでは変更とみなさない）: ``unchanged`` で通常更新可。
- lock変更: オフライン束（``wheelhouse/`` を含む展開先、または
  wheelhouse自体）との整合を判定する。新lockの全件について、
  名前・版が一致し sha256 が lock記載hashのいずれかと一致する
  wheelが束内に在る場合だけ ``offline_ready=True``。
  束が無い・読めない・wheel欠落・hash不一致・lock自体が
  解析不能・パッケージにlockが無い場合は判定不能として
  ``refused``（fail-closed）。整合が取れた場合だけ
  ``reinstall_required`` となり、呼び出し側が
  edge.update_venv の再導入経路を通して初めて適用できる。

判定は設置ファイル・子プロセスへ触れる前に行う（呼び出し側は
edge.update_apply.apply_package と tools.update_restart の
子停止前判定）。ネットワーク能力・署名関数は持たない。
オフライン束の置き場は引数 > 環境変数
AI_RESIDENT_UPDATE_OFFLINE_DEPS_DIR。symlinkは束・wheelとも
たどらない（配布元外への読み出しと差し替えを防ぐ）。
"""
from __future__ import annotations

import hashlib
import os
import re
from collections.abc import Mapping
from pathlib import Path

LOCK_FILENAME = "requirements-lock.txt"
ENV_OFFLINE_DEPS_DIR = "AI_RESIDENT_UPDATE_OFFLINE_DEPS_DIR"

_ENTRY = re.compile(
    r"^([A-Za-z0-9][A-Za-z0-9._-]*)==([^\s;\\]+)\s*(?:;\s*([^\\]+?)\s*)?$")
_HASH = re.compile(r"--hash=sha256:([0-9a-f]{64})")


class LockError(ValueError):
    """lock・オフライン束の不整合。reasonは機械判定用。"""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _normalize_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", str(name)).lower()


def parse_lock(content: bytes) -> dict[str, dict]:
    """lock本文を {正規化名: {version, hashes, marker}} へ解析する。

    形式は配布lockの実形式（``name==version [; marker] \\`` の後に
    ``--hash=sha256:...`` 継続行）だけを受け付ける。版固定でない
    行・hash無し・重複・未知の継続は解析不能として LockError。
    """
    try:
        text = bytes(content).decode("utf-8")
    except (UnicodeDecodeError, TypeError) as exc:
        raise LockError("lock_not_utf8") from exc
    # 継続行（行末バックスラッシュ）を論理行へ畳む。
    logical: list[str] = []
    buf = ""
    for raw in text.splitlines():
        line = raw.rstrip()
        if line.endswith("\\"):
            buf += line[:-1] + " "
            continue
        logical.append(buf + line)
        buf = ""
    if buf.strip():
        raise LockError("lock_dangling_continuation")
    entries: dict[str, dict] = {}
    for line in logical:
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        hashes = _HASH.findall(stripped)
        head = _HASH.sub("", stripped).strip()
        match = _ENTRY.match(head)
        if match is None:
            raise LockError(f"lock_entry_unparseable:{stripped[:40]}")
        name = _normalize_name(match.group(1))
        if name in entries:
            raise LockError(f"lock_duplicate_entry:{name}")
        if not hashes:
            raise LockError(f"lock_entry_without_hash:{name}")
        entries[name] = {
            "version": match.group(2),
            "hashes": frozenset(hashes),
            "marker": " ".join((match.group(3) or "").split()),
        }
    if not entries:
        raise LockError("lock_empty")
    return entries


def diff_locks(old: dict[str, dict], new: dict[str, dict]) -> dict:
    """旧・新lockの差分（追加・削除・変更の名前一覧）を返す。"""
    added = sorted(set(new) - set(old))
    removed = sorted(set(old) - set(new))
    changed = sorted(
        name for name in set(old) & set(new) if old[name] != new[name])
    return {"added": added, "removed": removed, "changed": changed}


def _wheelhouse_dir(offline_deps_dir: str) -> Path:
    root = Path(offline_deps_dir).expanduser()
    if root.is_symlink() or not root.is_dir():
        raise LockError("lock_changed_offline_bundle_missing")
    nested = root / "wheelhouse"
    if nested.is_dir() and not nested.is_symlink():
        return nested
    if nested.is_symlink():
        raise LockError("lock_changed_offline_bundle_symlink")
    return root


def check_offline_bundle(new_lock: dict[str, dict],
                         offline_deps_dir: str) -> str:
    """新lock全件がオフライン束のwheelで賄えるか判定する。

    賄えない場合は理由コード付き LockError。wheelファイル名は
    ``<dist>-<version>-...whl`` 形式で名前・版を照合し、実物の
    sha256 が lock記載hash集合に含まれることを必須とする。
    """
    if not str(offline_deps_dir or "").strip():
        raise LockError("lock_changed_offline_bundle_missing")
    wheelhouse = _wheelhouse_dir(str(offline_deps_dir).strip())
    wheels: dict[tuple[str, str], list[Path]] = {}
    try:
        children = sorted(wheelhouse.iterdir())
    except OSError as exc:
        raise LockError("lock_changed_offline_bundle_unreadable") from exc
    for child in children:
        if child.is_symlink() or not child.is_file():
            continue
        if not child.name.endswith(".whl"):
            continue
        parts = child.name[:-4].split("-")
        if len(parts) < 2:
            continue
        key = (_normalize_name(parts[0]), parts[1])
        wheels.setdefault(key, []).append(child)
    for name in sorted(new_lock):
        entry = new_lock[name]
        candidates = wheels.get((name, entry["version"]), [])
        if not candidates:
            raise LockError(f"lock_changed_wheel_missing:{name}")
        matched = False
        for wheel in candidates:
            try:
                digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
            except OSError:
                continue
            if digest in entry["hashes"]:
                matched = True
                break
        if not matched:
            raise LockError(f"lock_changed_wheel_hash_mismatch:{name}")
    return str(wheelhouse)


def judge_lock_change(install_dir: str,
                      files: Mapping[str, bytes],
                      offline_deps_dir: str = "",
                      environ: Mapping[str, str] | None = None) -> dict:
    """更新パッケージのlock変更を判定する。副作用は無い。

    戻り値 ``action``: ``unchanged``（通常更新可）/
    ``reinstall_required``（束整合済み。再導入実行が前提）/
    ``refused``（fail-closed。``reason`` が機械判定コード）。
    lock変更時は ``diff`` と ``venv_reinstall_required=True`` を
    載せ、オフライン束と整合した場合だけ ``offline_ready=True``
    と wheelhouse の実パスを載せる。
    """
    env = os.environ if environ is None else environ
    bundle = str(offline_deps_dir or env.get(ENV_OFFLINE_DEPS_DIR, "")
                 or "").strip()
    install_lock = Path(install_dir).expanduser() / LOCK_FILENAME
    package_lock = files.get(LOCK_FILENAME)
    if package_lock is None:
        if install_lock.is_file():
            return {"action": "refused",
                    "reason": "lock_missing_in_package",
                    "venv_reinstall_required": False,
                    "offline_ready": False}
        return {"action": "unchanged", "reason": "no_lock_either_side",
                "venv_reinstall_required": False, "offline_ready": False}
    try:
        new_lock = parse_lock(package_lock)
    except LockError as exc:
        return {"action": "refused",
                "reason": f"lock_unparseable_new:{exc.reason}",
                "venv_reinstall_required": False, "offline_ready": False}
    if install_lock.is_symlink() or not install_lock.is_file():
        old_lock: dict[str, dict] = {}
    else:
        try:
            old_lock = parse_lock(install_lock.read_bytes())
        except (LockError, OSError) as exc:
            reason = exc.reason if isinstance(exc, LockError) \
                else "lock_unreadable_current"
            return {"action": "refused",
                    "reason": f"lock_unparseable_current:{reason}",
                    "venv_reinstall_required": False,
                    "offline_ready": False}
    diff = diff_locks(old_lock, new_lock)
    if not (diff["added"] or diff["removed"] or diff["changed"]):
        return {"action": "unchanged", "reason": "lock_identical",
                "diff": diff, "venv_reinstall_required": False,
                "offline_ready": False}
    base = {"diff": diff, "venv_reinstall_required": True}
    try:
        wheelhouse = check_offline_bundle(new_lock, bundle)
    except LockError as exc:
        return {"action": "refused", "reason": exc.reason,
                "offline_ready": False, **base}
    return {"action": "reinstall_required",
            "reason": "lock_changed_offline_venv_reinstall",
            "offline_ready": True, "wheelhouse_dir": wheelhouse,
            **base}


__all__ = [
    "ENV_OFFLINE_DEPS_DIR", "LOCK_FILENAME", "LockError",
    "check_offline_bundle", "diff_locks", "judge_lock_change",
    "parse_lock",
]
