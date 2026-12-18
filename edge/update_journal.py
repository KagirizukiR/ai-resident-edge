"""edge.update_journal: 更新途中死ジャーナルと復旧材料の所有者。

署名付き更新の適用（edge.update_apply.apply_package）は、対象
ファイルの置換を始める前に、旧ファイル一式のスナップショットと
「適用中（applying）」ジャーナルを永続化する。監督プロセスが
適用・health確認の途中で死んでも（kill・電源断）、次回起動時に
ジャーナル＋設置先の実ファイルhashから状態を判定できる:

- 新版一式が揃っている（new_complete）: health実起動で確認でき
  れば新版へ確定し、できなければスナップショットから旧版へ戻す。
- 旧版一式が揃っている（old_complete）: 旧版へ確定する。
- 旧・新が混在する（partial）: 置換途中死であり、検証済み
  スナップショットから旧版へ戻して確定する。
- どちらでもない（manual）: VERSIONが旧・新どちらでもない、
  ファイルが旧・新どちらのhashとも一致しない、ジャーナルや
  スナップショットが壊れている場合は、設置ファイルへ一切触れず
  手動判断を要求する（証拠とデータを壊さないため）。

ジャーナルとスナップショットの既定置き場は設置先直下
（``.update-journal.json`` / ``.update-backup/``）。設置先は
systemd unit の ReadWritePaths に含まれるため、追加の書込許可
なしで永続化できる。環境変数 AI_RESIDENT_UPDATE_JOURNAL_FILE /
AI_RESIDENT_UPDATE_BACKUP_DIR か呼び出し側引数で移せる。

ジャーナルには版・tenant・ファイルhashだけを記録し、秘密値や
ファイル本文は入れない（本文はスナップショット側だけが持つ）。
署名関数は持たず、ネットワーク能力も持たない。
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
import time
from collections.abc import Mapping
from pathlib import Path

SCHEMA = "update-journal/1"
JOURNAL_FILENAME = ".update-journal.json"
BACKUP_DIRNAME = ".update-backup"
ENV_JOURNAL_FILE = "AI_RESIDENT_UPDATE_JOURNAL_FILE"
ENV_BACKUP_DIR = "AI_RESIDENT_UPDATE_BACKUP_DIR"
VERSION_MARKER = "VERSION"

PHASE_APPLYING = "applying"
PHASE_MANUAL_REQUIRED = "manual_required"
PENDING_PHASES = frozenset({PHASE_APPLYING, PHASE_MANUAL_REQUIRED})
SETTLED_PHASES = frozenset({
    "confirmed_new", "rolled_back_old", "confirmed_new_recovered",
    "confirmed_old_recovered", "recovered_old_from_backup",
    # manual_required からの明示選択回復（edge.manual_recovery）。
    "manual_recovered_old", "manual_recovered_new",
})
_ALL_PHASES = PENDING_PHASES | SETTLED_PHASES

# 更新パッケージが置き換えてはならない予約パス。ジャーナル自体や
# スナップショットをパッケージで上書きできると途中死回復が壊れる。
RECOVERY_LOG_FILENAME = ".update-recovery-log.jsonl"
# manual_required通知の保留記録（edge.manual_notify、第319波）。
NOTIFICATION_FILENAME = ".update-notification-pending.jsonl"
ARCHIVE_DIRNAME = BACKUP_DIRNAME + ".archive"
RESERVED_PATHS = frozenset({JOURNAL_FILENAME, RECOVERY_LOG_FILENAME,
                            NOTIFICATION_FILENAME})
# venv再導入（edge.update_venv、第323波）の作業dirも予約する。
# パッケージで .venv 一式を上書きできると再導入・復旧が壊れる。
RESERVED_PREFIXES = (BACKUP_DIRNAME + "/", ARCHIVE_DIRNAME + "/",
                     ".venv/", ".venv.update-staging/",
                     ".venv.update-prev/")


class JournalError(ValueError):
    """ジャーナル・スナップショットの不整合。reasonは機械判定用。"""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def journal_paths(install_dir: str, journal_file: str = "",
                  backup_dir: str = "",
                  environ: Mapping[str, str] | None = None,
                  ) -> tuple[Path, Path]:
    """ジャーナルとスナップショットの置き場を決める。

    優先順位は引数 > 環境変数 > 設置先直下の既定。
    """
    env = os.environ if environ is None else environ
    root = Path(install_dir).expanduser()
    journal = str(journal_file or env.get(ENV_JOURNAL_FILE, "")
                  or "").strip()
    backup = str(backup_dir or env.get(ENV_BACKUP_DIR, "")
                 or "").strip()
    return (Path(journal).expanduser() if journal
            else root / JOURNAL_FILENAME,
            Path(backup).expanduser() if backup
            else root / BACKUP_DIRNAME)


def reserved_package_paths(names) -> list[str]:
    """パッケージに含めてはならない予約パスの一覧を返す。"""
    bad = []
    for name in names:
        path = str(name)
        if path in RESERVED_PATHS or path.startswith(RESERVED_PREFIXES):
            bad.append(path)
    return sorted(bad)


def _safe_relpath(name: str) -> Path:
    rel = Path(str(name))
    if (not str(name) or rel.is_absolute() or ".." in rel.parts
            or str(rel) == "."):
        raise JournalError(f"unsafe_journal_path:{name}")
    return rel


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _file_sha256(path: Path) -> str | None:
    try:
        return _sha256(path.read_bytes())
    except OSError:
        return None


def _is_hash(value) -> bool:
    return (isinstance(value, str) and len(value) == 64
            and all(c in "0123456789abcdef" for c in value))


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


def _atomic_write(target: Path, content: bytes) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(target.parent),
                               suffix=".journal-tmp")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, target)
        _fsync_dir(target.parent)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def read_journal(journal_file: str | Path) -> dict | None:
    """ジャーナルを読む。無ければNone、壊れていればJournalError。"""
    path = Path(journal_file).expanduser()
    if not path.is_file():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise JournalError("journal_unreadable") from exc
    if not isinstance(payload, dict):
        raise JournalError("journal_not_object")
    if payload.get("schema") != SCHEMA:
        raise JournalError("journal_schema_unknown")
    if payload.get("phase") not in _ALL_PHASES:
        raise JournalError("journal_phase_unknown")
    for key in ("from_version", "to_version"):
        if not str(payload.get(key, "")).strip():
            raise JournalError(f"journal_{key}_missing")
    files = payload.get("files")
    if not isinstance(files, dict) or not files:
        raise JournalError("journal_files_missing")
    for name, entry in files.items():
        _safe_relpath(str(name))
        if not isinstance(entry, dict):
            raise JournalError(f"journal_file_entry_invalid:{name}")
        old, new = entry.get("old_sha256"), entry.get("new_sha256")
        if old is not None and not _is_hash(old):
            raise JournalError(f"journal_old_hash_invalid:{name}")
        if not _is_hash(new):
            raise JournalError(f"journal_new_hash_invalid:{name}")
    if VERSION_MARKER not in files:
        raise JournalError("journal_version_marker_missing")
    venv = payload.get("venv")
    if venv is not None:
        # venv再導入記録（第323波）。詳細な整合は
        # edge.update_venv.plan_from_journal が判定する。ここでは
        # 形だけを検証し、壊れた記録で回復を誤らせない。
        if not isinstance(venv, dict) or not venv.get("required"):
            raise JournalError("journal_venv_record_invalid")
        if venv.get("state") not in (
                "prepared", "staged", "swapped", "rollback_started",
                "confirmed_new", "rolled_back_old"):
            raise JournalError("journal_venv_state_unknown")
        for key in ("venv_dir", "staging_dir", "prev_dir"):
            if not str(venv.get(key, "")).strip():
                raise JournalError(f"journal_venv_path_missing:{key}")
    return payload


def pending_journal(journal_file: str | Path) -> dict | None:
    """未確定（applying / manual_required）ジャーナルだけを返す。"""
    journal = read_journal(journal_file)
    if journal is None or journal["phase"] not in PENDING_PHASES:
        return None
    return journal


def write_journal(journal_file: str | Path, journal: dict) -> dict:
    payload = dict(journal)
    payload["updated_at"] = time.time()
    _atomic_write(Path(journal_file).expanduser(),
                  (json.dumps(payload, ensure_ascii=False, indent=2,
                              sort_keys=True) + "\n").encode("utf-8"))
    return payload


def settle_journal(journal_file: str | Path, journal: dict,
                   phase: str, outcome: str = "") -> dict:
    if phase not in _ALL_PHASES:
        raise JournalError(f"journal_phase_unknown:{phase}")
    payload = dict(journal)
    payload["phase"] = phase
    payload["settled_at"] = time.time()
    if outcome:
        payload["outcome"] = outcome
    return write_journal(journal_file, payload)


def _write_snapshot(install: Path, backup_dir: Path,
                    entries: dict[str, dict]) -> None:
    """旧ファイル一式を一時dir経由で原子的に差し替えて保存する。

    保存後に読み戻してhash照合まで済ませる。ここが終わるまでは
    設置ファイルへ触れないため、途中死しても旧版のままである。
    """
    backup_dir.parent.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(dir=str(backup_dir.parent),
                                 prefix=backup_dir.name + ".tmp-"))
    try:
        for name, entry in entries.items():
            if entry["old_sha256"] is None:
                continue
            content = (install / _safe_relpath(name)).read_bytes()
            if _sha256(content) != entry["old_sha256"]:
                raise JournalError(f"snapshot_source_changed:{name}")
            target = tmp / "files" / _safe_relpath(name)
            target.parent.mkdir(parents=True, exist_ok=True)
            _atomic_write(target, content)
        manifest = {"schema": SCHEMA,
                    "files": {name: entry["old_sha256"]
                              for name, entry in entries.items()}}
        _atomic_write(tmp / "snapshot.json",
                      (json.dumps(manifest, ensure_ascii=False,
                                  indent=2, sort_keys=True)
                       + "\n").encode("utf-8"))
        if backup_dir.is_symlink():
            raise JournalError("backup_dir_is_symlink")
        if backup_dir.exists():
            shutil.rmtree(backup_dir)
        os.replace(tmp, backup_dir)
        _fsync_dir(backup_dir.parent)
    finally:
        if tmp.exists():
            shutil.rmtree(tmp, ignore_errors=True)


def verify_snapshot(backup_dir: str | Path, journal: dict) -> str:
    """スナップショットがジャーナルの旧hashと一致するか検証する。

    戻り値は空文字（正常）か理由コード。復旧材料が壊れている
    状態で設置ファイルへ触れないための事前判定である。
    """
    root = Path(backup_dir).expanduser()
    if root.is_symlink() or not root.is_dir():
        return "snapshot_missing"
    try:
        manifest = json.loads(
            (root / "snapshot.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return "snapshot_manifest_unreadable"
    if not isinstance(manifest, dict) \
            or manifest.get("schema") != SCHEMA:
        return "snapshot_schema_unknown"
    declared = manifest.get("files")
    expected = {name: entry["old_sha256"]
                for name, entry in journal["files"].items()}
    if declared != expected:
        return "snapshot_manifest_mismatch"
    for name, old_hash in expected.items():
        target = root / "files" / _safe_relpath(name)
        if old_hash is None:
            if target.exists():
                return f"snapshot_unexpected_file:{name}"
            continue
        if target.is_symlink() or _file_sha256(target) != old_hash:
            return f"snapshot_file_mismatch:{name}"
    return ""


def archive_dir_for(backup_dir: str | Path) -> Path:
    """置き換え済み（superseded）スナップショット世代の置き場。

    現行スナップショット（backup_dir そのもの）は次回更新で新しい
    旧一式へ差し替わる。その前に確定済み世代をここへ退避し、
    保持期間管理（edge.manual_recovery）の対象にする。現行回復に
    必要な材料と、整理してよい旧世代を場所で分けるためである。
    """
    backup = Path(backup_dir).expanduser()
    return backup.parent / (backup.name + ".archive")


def archive_settled_snapshot(backup_dir: str | Path,
                             journal: dict) -> str:
    """確定済みスナップショットを世代archiveへ退避する。

    戻り値は退避先パス（退避不要なら空文字）。未確定ジャーナルの
    スナップショットは現行回復材料であり、ここでは決して動かさ
    ない。退避はコピー＋読み戻しhash照合の後に元を消す順序で、
    途中死してもどちらか一方に材料が残る。
    """
    if journal.get("phase") not in SETTLED_PHASES:
        return ""
    backup = Path(backup_dir).expanduser()
    if backup.is_symlink() or not backup.is_dir():
        return ""
    if verify_snapshot(backup, journal):
        return ""
    stamp = int(float(journal.get("settled_at")
                      or journal.get("updated_at") or time.time()))
    name = (f"{stamp}-{journal.get('from_version', '')}"
            f"-to-{journal.get('to_version', '')}")
    archive_root = archive_dir_for(backup)
    dest = archive_root / name
    suffix = 1
    while dest.exists():
        suffix += 1
        dest = archive_root / f"{name}-{suffix}"
    archive_root.mkdir(parents=True, exist_ok=True)
    tmp = Path(tempfile.mkdtemp(dir=str(archive_root),
                                 prefix=".archive-tmp-"))
    try:
        shutil.copytree(backup, tmp, dirs_exist_ok=True)
        meta = {
            "schema": SCHEMA,
            "phase": journal["phase"],
            "from_version": journal.get("from_version", ""),
            "to_version": journal.get("to_version", ""),
            "tenant_id": journal.get("tenant_id", ""),
            "manifest_signature": journal.get(
                "manifest_signature", ""),
            "settled_at": journal.get("settled_at"),
            "archived_at": time.time(),
            "files": journal.get("files", {}),
        }
        _atomic_write(tmp / "generation.json",
                      (json.dumps(meta, ensure_ascii=False, indent=2,
                                  sort_keys=True) + "\n")
                      .encode("utf-8"))
        if verify_snapshot(tmp, journal):
            raise JournalError("snapshot_archive_verify_failed")
        os.replace(tmp, dest)
        _fsync_dir(archive_root)
    finally:
        if tmp.exists():
            shutil.rmtree(tmp, ignore_errors=True)
    shutil.rmtree(backup)
    _fsync_dir(backup.parent)
    return str(dest)


def begin_update(install_dir: str, *, journal_file: str = "",
                 backup_dir: str = "", from_version: str,
                 to_version: str, tenant_id: str,
                 manifest: dict, files: Mapping[str, bytes],
                 environ: Mapping[str, str] | None = None,
                 venv_record: dict | None = None) -> dict:
    """適用前にスナップショットとapplyingジャーナルを永続化する。

    未確定ジャーナルが残っている場合は上書きせずJournalError
    （journal_recovery_pending）で拒否する。回復材料を次の更新で
    潰さないためであり、起動時回復で確定させてから再試行する。
    """
    install = Path(install_dir).expanduser()
    journal_path, backup_path = journal_paths(
        install_dir, journal_file, backup_dir, environ)
    try:
        existing = read_journal(journal_path)
    except JournalError as exc:
        raise JournalError("journal_recovery_pending") from exc
    if existing is not None and existing["phase"] in PENDING_PHASES:
        raise JournalError("journal_recovery_pending")
    entries: dict[str, dict] = {}
    for name, content in files.items():
        _safe_relpath(str(name))
        entries[str(name)] = {
            "old_sha256": _file_sha256(install / _safe_relpath(str(name))),
            "new_sha256": _sha256(bytes(content)),
        }
    entries[VERSION_MARKER] = {
        "old_sha256": _file_sha256(install / VERSION_MARKER),
        "new_sha256": _sha256((str(to_version) + "\n").encode("utf-8")),
    }
    if existing is not None:
        # 前回確定済み世代は上書きで消さずarchiveへ退避する。
        # 保持期間を過ぎた旧世代だけが整理対象になる。
        archive_settled_snapshot(backup_path, existing)
    _write_snapshot(install, backup_path, entries)
    journal = {
        "schema": SCHEMA,
        "phase": PHASE_APPLYING,
        "from_version": str(from_version),
        "to_version": str(to_version),
        "tenant_id": str(tenant_id),
        "manifest_signature": str(manifest.get("signature", "")),
        "backup_dir": str(backup_path),
        "files": entries,
        "started_at": time.time(),
    }
    if venv_record is not None:
        # lock変更版のvenv再導入（第323波）。状態遷移は
        # write_journal で更新し、途中kill回復が旧/新venvの
        # どちらへ確定すべきかをこの記録と実markerで判定する。
        journal["venv"] = dict(venv_record)
    reason = verify_snapshot(backup_path, journal)
    if reason:
        raise JournalError(reason)
    return write_journal(journal_path, journal)


def classify_install(install_dir: str, journal: dict) -> dict:
    """設置先の実状態を旧・新・混在・手動判断のいずれかに分類する。

    判定材料はVERSIONマーカーとジャーナル記載ファイルのhashだけ
    であり、ファイルへは触れない。
    """
    install = Path(install_dir).expanduser()
    try:
        version = (install / VERSION_MARKER).read_text(
            encoding="utf-8").strip()
    except OSError:
        version = ""
    if version not in (journal["from_version"],
                       journal["to_version"]):
        return {"state": "manual", "reason": "version_neither",
                "version": version}
    states: dict[str, str] = {}
    for name, entry in journal["files"].items():
        current = _file_sha256(install / _safe_relpath(name))
        if entry["old_sha256"] == entry["new_sha256"] \
                and current == entry["new_sha256"]:
            # 旧・新で内容が変わらないファイルは判定材料にならない。
            # new扱いにすると旧版一式でもpartialになり、不要な
            # スナップショット復旧が走る（第322波実測で検出）。
            states[name] = "both"
        elif current == entry["new_sha256"]:
            states[name] = "new"
        elif current == entry["old_sha256"]:
            states[name] = "old"
        else:
            return {"state": "manual",
                    "reason": f"file_neither:{name}",
                    "version": version}
    unique = set(states.values()) - {"both"}
    if unique <= {"new"} and version == journal["to_version"]:
        state = "new_complete"
    elif unique <= {"old"} and version == journal["from_version"]:
        state = "old_complete"
    else:
        # 旧・新の混在、またはVERSION切替直前/直後の途中死。
        state = "partial"
    return {"state": state, "reason": "", "version": version,
            "file_states": states}


# 原子置換の一時ファイル接尾辞。適用・復旧の途中でSIGKILLされると
# 対象dirへ残り、ジャーナル分類にも復旧にも現れないため、回復確定
# 時に掃除する（第322波実測で残存を検出）。
STALE_TEMP_SUFFIXES = (".update", ".journal-tmp")


def cleanup_stale_update_temps(install_dir: str,
                               journal: dict | None = None) -> int:
    """設置先に残った更新用一時ファイルを消し、件数を返す。

    ジャーナル記載ファイル自体は対象にしない。symlinkはたどらず、
    通常ファイルだけを消す。
    """
    install = Path(install_dir).expanduser()
    declared = set((journal or {}).get("files") or ())
    removed = 0
    if not install.is_dir():
        return 0
    # venv一式（数百MB・数万ファイル）へは降りない。掃除対象は
    # 設置ファイル側の一時ファイルだけである。
    skip_dirs = {BACKUP_DIRNAME, ARCHIVE_DIRNAME, ".venv",
                 ".venv.update-staging", ".venv.update-prev"}
    for dirpath, dirnames, filenames in os.walk(install):
        dirnames[:] = [d for d in dirnames if d not in skip_dirs
                       and not Path(dirpath, d).is_symlink()]
        for filename in filenames:
            path = Path(dirpath, filename)
            if path.is_symlink():
                continue
            rel = str(path.relative_to(install))
            if rel in declared:
                continue
            if path.name.endswith(STALE_TEMP_SUFFIXES):
                try:
                    path.unlink()
                    removed += 1
                except OSError:
                    pass
    return removed


def restore_snapshot(install_dir: str, journal: dict,
                     backup_dir: str | Path) -> None:
    """検証済みスナップショットから旧ファイル一式を復旧する。

    検証に失敗したら設置ファイルへ一切触れずJournalError。
    VERSIONマーカーは最後に戻すため、復旧途中で死んでも
    ジャーナルは未確定のままで次回起動時に再試行できる。
    """
    reason = verify_snapshot(backup_dir, journal)
    if reason:
        raise JournalError(reason)
    install = Path(install_dir).expanduser()
    backup = Path(backup_dir).expanduser()
    names = [name for name in journal["files"]
             if name != VERSION_MARKER] + [VERSION_MARKER]
    for name in names:
        entry = journal["files"][name]
        target = install / _safe_relpath(name)
        if entry["old_sha256"] is None:
            if target.exists():
                target.unlink()
                _fsync_dir(target.parent)
        else:
            content = (backup / "files"
                       / _safe_relpath(name)).read_bytes()
            _atomic_write(target, content)
    cleanup_stale_update_temps(install_dir, journal)


__all__ = [
    "ARCHIVE_DIRNAME", "BACKUP_DIRNAME", "ENV_BACKUP_DIR",
    "ENV_JOURNAL_FILE", "JOURNAL_FILENAME", "JournalError",
    "PENDING_PHASES", "PHASE_APPLYING", "PHASE_MANUAL_REQUIRED",
    "NOTIFICATION_FILENAME", "RECOVERY_LOG_FILENAME", "SCHEMA",
    "SETTLED_PHASES", "STALE_TEMP_SUFFIXES",
    "archive_dir_for", "cleanup_stale_update_temps", "archive_settled_snapshot", "begin_update",
    "classify_install", "journal_paths",
    "pending_journal", "read_journal", "reserved_package_paths",
    "restore_snapshot", "settle_journal", "verify_snapshot",
    "write_journal",
]
