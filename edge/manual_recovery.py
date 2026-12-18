"""edge.manual_recovery: manual_required 回復運用入口と保持管理。

更新途中死ジャーナル（edge.update_journal）が「旧・新どちらでも
ない」状態を検出すると、監督入口は設置ファイルへ触れず
manual_required で終了し続ける。本モジュールはその先の運用入口
であり、次の3つだけを持つ。

1. 状態診断（diagnose）: 何がどう混在しているかを読み取り専用で
   一覧化する（ファイルごとの旧/新/どちらでもない/欠落、VERSION、
   ジャーナル、スナップショット検証結果、選択肢ごとの可否）。
2. 明示選択回復（execute_choice）: 運用者が選択肢
   （restore_old = スナップショットから旧版復旧 /
   reapply_new = 同一署名パッケージの新版再適用 /
   continue_manual = 手動判断継続）と確認文字列・実施者・理由を
   明示した場合だけ実行する。選択・確認記録が無い、または記録を
   書けない場合は設置ファイルへ一切触れない。実行前（意図）と
   実行後（health結果まで）の記録を回復ログへ残す。
3. スナップショット保持管理（snapshot_retention /
   cleanup_expired_snapshots）: 既定保持期間は30日。整理できる
   のは保持期間を過ぎた置き換え済み（archive）世代だけであり、
   現行回復に必要なスナップショット（未確定ジャーナルが指す現行
   材料）と、確定済みの最新世代（現行の手動復旧材料）は削除を
   拒否する。削除は明示確認＋記録付きでのみ行う。

health確認そのものは呼び出し側（tools.manual_recovery）が実
プロセス起動で行い、本モジュールへ callable として渡す。本
モジュールは署名関数もネットワーク能力も持たない。再適用では
パッケージの署名・期限・hash検証を edge.update.UpdateManager
（公開鍵のみ）へ委ね、さらにジャーナル記録の版・署名と完全
一致するパッケージだけを受け付ける（別物の差し替え防止）。
"""
from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import replace as _dataclass_replace
from pathlib import Path

import edge.manual_notify as manual_notify
from .update import UpdateManager
from .update_journal import (PENDING_PHASES, RECOVERY_LOG_FILENAME,
                             SETTLED_PHASES, VERSION_MARKER,
                             JournalError, archive_dir_for,
                             journal_paths, read_journal,
                             restore_snapshot, settle_journal,
                             verify_snapshot)
from .update_lock import (LOCK_FILENAME, LockError,
                          check_offline_bundle, judge_lock_change,
                          parse_lock)
from .update_venv import (VenvError, build_staging,
                          cleanup_after_confirm_new, ensure_new,
                          ensure_old, plan_from_journal,
                          timeout_from_env, venv_state)

# スナップショット保持期間の既定値（日）。確定済み最新世代は
# 期間内はもちろん、置き換えられるまで削除対象にしない。整理
# 対象は archive へ退避された旧世代のうち期間超過分だけである。
DEFAULT_RETENTION_DAYS = 30.0
ENV_RETENTION_DAYS = "AI_RESIDENT_SNAPSHOT_RETENTION_DAYS"

CHOICE_RESTORE_OLD = "restore_old"
CHOICE_REAPPLY_NEW = "reapply_new"
CHOICE_CONTINUE_MANUAL = "continue_manual"
CHOICES = (CHOICE_RESTORE_OLD, CHOICE_REAPPLY_NEW,
           CHOICE_CONTINUE_MANUAL)


class ManualRecoveryError(ValueError):
    """回復入口の拒否。reasonは機械判定用。"""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _file_sha256(path: Path) -> str | None:
    try:
        return _sha256(path.read_bytes())
    except OSError:
        return None


def _safe_relpath(name: str) -> Path:
    rel = Path(str(name))
    if (not str(name) or rel.is_absolute() or ".." in rel.parts
            or str(rel) == "."):
        raise ManualRecoveryError(f"unsafe_journal_path:{name}")
    return rel


def _atomic_write(target: Path, content: bytes) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(target.parent),
                               suffix=".manual-recovery-tmp")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, target)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def recovery_log_path(install_dir: str, journal_file: str = "",
                      environ: Mapping[str, str] | None = None,
                      ) -> Path:
    """回復記録ログの置き場。ジャーナルと同じdirに置く。"""
    journal_path, _backup = journal_paths(
        install_dir, journal_file, "", environ)
    return journal_path.parent / RECOVERY_LOG_FILENAME


def append_recovery_record(log_path: str | Path, record: dict) -> dict:
    """回復記録を1行JSONで追記しfsyncする。失敗は例外で伝える。

    記録できない状態で設置ファイルを変更しないための前提条件
    であり、呼び出し側は実行前に必ずこれを通す。
    """
    path = Path(log_path).expanduser()
    payload = dict(record)
    payload.setdefault("record_id", uuid.uuid4().hex)
    payload.setdefault("at", time.time())
    path.parent.mkdir(parents=True, exist_ok=True)
    line = json.dumps(payload, ensure_ascii=False,
                      sort_keys=True) + "\n"
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(line)
        handle.flush()
        os.fsync(handle.fileno())
    return payload


def _resolve_backup(install_dir: str, journal: dict | None,
                    journal_file: str, backup_dir: str,
                    environ: Mapping[str, str] | None) -> tuple[Path, Path]:
    journal_path, backup_path = journal_paths(
        install_dir, journal_file, backup_dir, environ)
    env = os.environ if environ is None else environ
    if (not backup_dir
            and not env.get("AI_RESIDENT_UPDATE_BACKUP_DIR")
            and journal and journal.get("backup_dir")):
        backup_path = Path(str(journal["backup_dir"])).expanduser()
    return journal_path, backup_path


def diagnose(install_dir: str, *, journal_file: str = "",
             backup_dir: str = "",
             environ: Mapping[str, str] | None = None,
             offline_deps_dir: str = "") -> dict:
    """manual_required 状態を読み取り専用で診断する。

    設置ファイル・ジャーナル・スナップショットへは一切書かない。
    戻り値にはファイルごとの状態一覧と、選択肢ごとの可否・
    阻害理由を含める。本文・秘密値は含めない（hashのみ）。
    """
    install = Path(install_dir).expanduser()
    journal_path, backup_path = journal_paths(
        install_dir, journal_file, backup_dir, environ)
    base = {"install_dir": str(install),
            "journal_file": str(journal_path),
            "backup_dir": str(backup_path),
            "recovery_log": str(recovery_log_path(
                install_dir, journal_file, environ)),
            # 通知保留の可視化（第319波、読み取り専用）。
            "notification": manual_notify.status(
                manual_notify.notification_path(
                    install_dir, journal_file, environ))}
    try:
        journal = read_journal(journal_path)
    except JournalError as exc:
        return {**base, "state": "manual_required",
                "reason": exc.reason, "journal": None,
                "files": [], "counts": {},
                "snapshot": {"ok": False, "reason": "journal_unreadable"},
                "options": _options(restore_blocker=exc.reason,
                                    reapply_blocker=exc.reason)}
    if journal is None:
        return {**base, "state": "no_journal", "reason": "",
                "journal": None, "files": [], "counts": {},
                "snapshot": {"ok": False, "reason": "snapshot_missing"},
                "options": _options(restore_blocker="no_journal",
                                    reapply_blocker="no_journal")}
    journal_path, backup_path = _resolve_backup(
        install_dir, journal, journal_file, backup_dir, environ)
    base["backup_dir"] = str(backup_path)
    try:
        version = (install / VERSION_MARKER).read_text(
            encoding="utf-8").strip()
    except OSError:
        version = ""
    if version == journal["from_version"]:
        version_state = "old"
    elif version == journal["to_version"]:
        version_state = "new"
    else:
        version_state = "neither"
    files = []
    counts = {"old": 0, "new": 0, "neither": 0, "missing": 0}
    for name in sorted(journal["files"]):
        entry = journal["files"][name]
        current = _file_sha256(install / _safe_relpath(name))
        if current is None and entry["old_sha256"] is not None:
            state = "missing"
        elif current == entry["new_sha256"]:
            state = "new"
        elif current == entry["old_sha256"]:
            state = "old"
        else:
            state = "neither"
        counts[state] += 1
        files.append({"path": name, "state": state,
                      "current_sha256": current,
                      "old_sha256": entry["old_sha256"],
                      "new_sha256": entry["new_sha256"]})
    snapshot_reason = verify_snapshot(backup_path, journal)
    # venv再導入記録（第323波）。診断は読み取り専用のまま、
    # venvの実位置と選択肢ごとの阻害理由を可視化する。
    venv_info = None
    venv_blocker = ""
    try:
        venv_plan_diag = plan_from_journal(journal)
    except VenvError as exc:
        venv_plan_diag = None
        venv_blocker = exc.reason
    if venv_plan_diag is not None:
        state_now = venv_state(venv_plan_diag)
        venv_info = {
            "state": (journal.get("venv") or {}).get("state", ""),
            "current": state_now["current"],
            "staging": state_now["staging"],
            "prev": state_now["prev"],
            "venv_dir": str(venv_plan_diag.venv_dir)}
    pending = journal["phase"] in PENDING_PHASES
    if not pending:
        state = "settled"
        reason = ""
    elif counts["neither"] or counts["missing"] \
            or version_state == "neither":
        state = "manual_required"
        reason = (journal.get("outcome")
                  or ("version_neither" if version_state == "neither"
                      else "file_neither"))
    elif counts["old"] and counts["new"]:
        state = "partial"
        reason = "old_new_mixed"
    elif counts["new"]:
        state = "new_complete"
        reason = ""
    else:
        state = "old_complete"
        reason = ""
    if snapshot_reason and pending and state != "old_complete":
        state = "manual_required"
        reason = reason or snapshot_reason
    restore_blocker = ""
    reapply_blocker = ""
    if venv_blocker:
        restore_blocker = reapply_blocker = venv_blocker
    elif venv_info is not None and pending:
        # 旧版復旧は旧venvが失われている場合だけ不可。新版再適用は
        # 新venvが現行/stagingに無い場合、オフライン束の指定が
        # 無ければ再構築できないため不可とする。
        if venv_info["current"] == "new" \
                and venv_info["prev"] == "absent":
            restore_blocker = "venv_old_missing"
        if venv_info["current"] != "new" \
                and venv_info["staging"] != "new" \
                and not str(offline_deps_dir or "").strip():
            reapply_blocker = "reapply_venv_bundle_required"
    if not pending:
        restore_blocker = reapply_blocker = "journal_settled"
    elif snapshot_reason:
        # 旧版へ戻す材料が壊れている間は、復旧も再適用（失敗時の
        # 戻し先が無い）も受け付けない。
        restore_blocker = reapply_blocker = snapshot_reason
    return {
        **base, "state": state, "reason": reason,
        "journal": {"phase": journal["phase"],
                    "from_version": journal["from_version"],
                    "to_version": journal["to_version"],
                    "tenant_id": journal.get("tenant_id", ""),
                    "manifest_signature": journal.get(
                        "manifest_signature", ""),
                    "started_at": journal.get("started_at"),
                    "settled_at": journal.get("settled_at"),
                    "outcome": journal.get("outcome", "")},
        "version": version, "version_state": version_state,
        "files": files, "counts": counts,
        "snapshot": {"ok": not snapshot_reason,
                     "reason": snapshot_reason,
                     "backup_dir": str(backup_path)},
        "venv": venv_info,
        "options": _options(restore_blocker=restore_blocker,
                            reapply_blocker=reapply_blocker),
    }


def _options(*, restore_blocker: str, reapply_blocker: str) -> list[dict]:
    return [
        {"choice": CHOICE_RESTORE_OLD,
         "available": not restore_blocker,
         "blocker": restore_blocker,
         "effect": "検証済みスナップショットから旧版一式へ復旧し"
                   "health確認後に旧版で確定する"},
        {"choice": CHOICE_REAPPLY_NEW,
         "available": not reapply_blocker,
         "blocker": reapply_blocker,
         "effect": "ジャーナルと版・署名が一致する署名付き"
                   "パッケージを再適用しhealth確認後に新版で確定"
                   "する（health失敗時は旧版へ戻す）"},
        {"choice": CHOICE_CONTINUE_MANUAL,
         "available": True, "blocker": "",
         "effect": "設置ファイルへ触れず手動判断を継続する"
                   "（記録だけ残しmanual_requiredのまま）"},
    ]


def _diagnosis_digest(diagnosis: dict) -> str:
    material = {k: diagnosis.get(k) for k in
                ("state", "reason", "journal", "version", "counts",
                 "snapshot")}
    material["files"] = [(f["path"], f["state"],
                          f["current_sha256"])
                         for f in diagnosis.get("files", [])]
    return _sha256(json.dumps(material, ensure_ascii=False,
                              sort_keys=True).encode("utf-8"))


def execute_choice(install_dir: str, *, choice: str, confirm: str,
                   actor: str, reason: str,
                   health_check: Callable[[], bool],
                   manifest: dict | None = None,
                   files: Mapping[str, bytes] | None = None,
                   verify_public_key: str = "",
                   now: float | None = None,
                   journal_file: str = "", backup_dir: str = "",
                   environ: Mapping[str, str] | None = None,
                   offline_deps_dir: str = "",
                   venv_timeout_seconds: float | None = None) -> dict:
    """明示選択＋確認記録のもとでだけ回復を実行する。

    前提条件（いずれか欠ければ設置ファイル無変更で拒否）:
    - choice が既知の選択肢で、confirm が choice と完全一致する
    - actor と reason が空でない
    - ジャーナルが未確定（applying / manual_required）である
    - 実行前記録（意図＋診断digest）を回復ログへ書ける
    restore_old / reapply_new は実行後に health_check を通し、
    結果まで記録する。health不成立では確定せず
    manual_required のまま残す（reapply_new のhealth失敗時は
    スナップショットから旧版へ戻して旧版healthまで確認し、
    通れば旧版で確定する）。
    """
    if choice not in CHOICES:
        raise ManualRecoveryError(f"unknown_choice:{choice}")
    if confirm != choice:
        raise ManualRecoveryError("confirmation_mismatch")
    if not str(actor).strip():
        raise ManualRecoveryError("actor_required")
    if not str(reason).strip():
        raise ManualRecoveryError("reason_required")
    diagnosis = diagnose(install_dir, journal_file=journal_file,
                         backup_dir=backup_dir, environ=environ,
                         offline_deps_dir=offline_deps_dir)
    if diagnosis["state"] in ("no_journal", "settled"):
        raise ManualRecoveryError(
            f"journal_not_pending:{diagnosis['state']}")
    option = next(o for o in diagnosis["options"]
                  if o["choice"] == choice)
    if not option["available"]:
        raise ManualRecoveryError(
            f"choice_unavailable:{choice}:{option['blocker']}")
    journal_path, backup_path = _resolve_backup(
        install_dir, read_journal(diagnosis["journal_file"]),
        journal_file, backup_dir, environ)
    journal = read_journal(journal_path)
    assert journal is not None
    # reapply_new のパッケージ検証は記録・変更の前に済ませる。
    if choice == CHOICE_REAPPLY_NEW:
        _verify_reapply_package(journal, manifest, files,
                                verify_public_key,
                                time.time() if now is None else now)
    log_path = Path(diagnosis["recovery_log"])
    intent = append_recovery_record(log_path, {
        "event": "manual_recovery.intent", "choice": choice,
        "actor": str(actor), "reason": str(reason),
        "from_version": journal["from_version"],
        "to_version": journal["to_version"],
        "diagnosis_state": diagnosis["state"],
        "diagnosis_digest": _diagnosis_digest(diagnosis),
        "counts": diagnosis["counts"]})
    install = Path(install_dir).expanduser()

    def _probe() -> bool:
        try:
            return bool(health_check())
        except Exception:
            return False

    def _notify(event: str) -> dict:
        """回復・継続の結果を通知保留へ記録する（第319波）。

        最小payloadだけを残し、実配送は常駐子→Coreの既存通知
        経路が所有する。記録失敗で回復結果は変えず可視化する。
        """
        try:
            return manual_notify.record_event(
                install_dir, event,
                from_version=journal["from_version"],
                to_version=journal["to_version"],
                diagnosis_ref=_diagnosis_digest(diagnosis),
                now=now, journal_file=journal_file,
                environ=environ)
        except Exception as exc:
            return {"recorded": False, "suppressed": False,
                    "error": type(exc).__name__}

    def _finish(result: dict) -> dict:
        record = append_recovery_record(log_path, {
            "event": "manual_recovery.outcome",
            "intent_record_id": intent["record_id"],
            "choice": choice, "actor": str(actor),
            **{k: result[k] for k in
               ("action", "version", "healthy", "journal_phase")
               if k in result}})
        result["intent_record_id"] = intent["record_id"]
        result["outcome_record_id"] = record["record_id"]
        result["recovery_log"] = str(log_path)
        # 回復完了でescalation停止、未回復は発生の再通知対象。
        # 同一状態の間隔内再記録は保留側で抑制される。
        result["notification"] = _notify(
            "manual_recovered"
            if result.get("journal_phase") in SETTLED_PHASES
            else "manual_required")
        return result

    if choice == CHOICE_CONTINUE_MANUAL:
        # 設置ファイルにもジャーナルにも触れない。記録だけ残す。
        return _finish({"action": "continue_manual",
                        "version": diagnosis["version"],
                        "healthy": False,
                        "journal_phase": journal["phase"],
                        "files_touched": False})
    try:
        venv_plan = plan_from_journal(journal)
    except VenvError as exc:
        raise ManualRecoveryError(exc.reason) from exc
    if choice == CHOICE_RESTORE_OLD:
        restore_snapshot(install_dir, journal, backup_path)
        if venv_plan is not None:
            try:
                ensure_old(venv_plan)
            except VenvError as exc:
                raise ManualRecoveryError(exc.reason) from exc
            journal["venv"] = venv_plan.journal_record(
                "rolled_back_old")
        healthy = _probe()
        if healthy:
            settle_journal(journal_path, journal,
                           "manual_recovered_old",
                           outcome="manual_restore_old_health_ok")
            phase = "manual_recovered_old"
        else:
            settle_journal(journal_path, journal, "manual_required",
                           outcome="manual_restore_old_health_failed")
            phase = "manual_required"
        return _finish({"action": "restore_old",
                        "version": journal["from_version"],
                        "healthy": healthy, "journal_phase": phase,
                        "files_touched": True})
    # reapply_new: lock変更版は新venvを現行へ確定してから
    # ファイルを置換する（第323波）。新venvが現行/stagingに
    # 無ければオフライン束から再構築する。束整合が取れない
    # 場合は設置ファイル無変更で拒否する。
    assert manifest is not None and files is not None
    if venv_plan is not None:
        try:
            ensure_new(venv_plan)
        except VenvError as exc:
            if exc.reason != "venv_new_not_staged":
                raise ManualRecoveryError(exc.reason) from exc
            judgment = judge_lock_change(
                install_dir, {str(k): bytes(v)
                              for k, v in files.items()},
                offline_deps_dir=offline_deps_dir, environ=environ)
            # 現行lockが既に新lockの場合（ファイル置換済み）は
            # judgeがunchangedになるため、束整合だけを直接見る。
            wheelhouse = judgment.get("wheelhouse_dir", "")
            if not wheelhouse and offline_deps_dir:
                try:
                    wheelhouse = check_offline_bundle(
                        parse_lock(bytes(files[LOCK_FILENAME])),
                        offline_deps_dir)
                except LockError as bundle_exc:
                    raise ManualRecoveryError(
                        bundle_exc.reason) from bundle_exc
            if not wheelhouse:
                raise ManualRecoveryError(
                    "reapply_venv_bundle_required")
            venv_plan = _dataclass_replace(
                venv_plan, wheelhouse_dir=wheelhouse)
            try:
                build_staging(
                    venv_plan, bytes(files[LOCK_FILENAME]),
                    timeout_seconds=(
                        venv_timeout_seconds
                        if venv_timeout_seconds is not None
                        else timeout_from_env(environ)))
                ensure_new(venv_plan)
            except VenvError as build_exc:
                try:
                    ensure_old(venv_plan)
                except VenvError:
                    pass
                raise ManualRecoveryError(
                    build_exc.reason) from build_exc
        journal["venv"] = venv_plan.journal_record("swapped")
    for name in sorted(files):
        _atomic_write(install / _safe_relpath(name),
                      bytes(files[name]))
    _atomic_write(install / VERSION_MARKER,
                  (journal["to_version"] + "\n").encode("utf-8"))
    healthy = _probe()
    if healthy:
        if venv_plan is not None:
            journal["venv"] = venv_plan.journal_record(
                "confirmed_new")
        settle_journal(journal_path, journal, "manual_recovered_new",
                       outcome="manual_reapply_new_health_ok")
        if venv_plan is not None:
            try:
                cleanup_after_confirm_new(venv_plan)
            except VenvError:
                pass  # 確定済み掃除は監督入口の次回起動でも行う
        return _finish({"action": "reapply_new",
                        "version": journal["to_version"],
                        "healthy": True,
                        "journal_phase": "manual_recovered_new",
                        "files_touched": True})
    # health失敗: スナップショットから旧版へ戻し旧版healthを確認。
    restore_snapshot(install_dir, journal, backup_path)
    if venv_plan is not None:
        try:
            ensure_old(venv_plan)
        except VenvError as exc:
            raise ManualRecoveryError(exc.reason) from exc
        journal["venv"] = venv_plan.journal_record("rolled_back_old")
    old_healthy = _probe()
    if old_healthy:
        settle_journal(journal_path, journal, "manual_recovered_old",
                       outcome="manual_reapply_new_health_failed"
                               "_rolled_back_old")
        phase = "manual_recovered_old"
    else:
        settle_journal(journal_path, journal, "manual_required",
                       outcome="manual_reapply_new_health_failed"
                               "_old_health_failed")
        phase = "manual_required"
    return _finish({"action": "reapply_new_rolled_back",
                    "version": journal["from_version"],
                    "healthy": old_healthy, "journal_phase": phase,
                    "files_touched": True})


def _verify_reapply_package(journal: dict, manifest, files,
                            verify_public_key: str,
                            now: float) -> None:
    if manifest is None or files is None:
        raise ManualRecoveryError("reapply_package_required")
    if str(manifest.get("version", "")) != journal["to_version"]:
        raise ManualRecoveryError("reapply_version_mismatch")
    if str(manifest.get("signature", "")) != str(
            journal.get("manifest_signature", "")):
        raise ManualRecoveryError("reapply_signature_mismatch")
    if not str(verify_public_key).strip():
        raise ManualRecoveryError("verify_public_key_required")
    # 期限切れパッケージの再適用は受け付けない（verify_packageが
    # 署名・期限・版・hashを一括検証する。現在版は旧版を渡す）。
    manager = UpdateManager(journal["from_version"],
                            verify_public_key)
    verdict = manager.verify_package(
        manifest, {str(k): bytes(v) for k, v in files.items()}, now)
    if not verdict.ok:
        raise ManualRecoveryError(
            f"reapply_package_refused:{verdict.reason}")
    declared = {str(k): str(v) for k, v in
                (manifest.get("files") or {}).items()}
    journal_new = {name: entry["new_sha256"]
                   for name, entry in journal["files"].items()
                   if name != VERSION_MARKER}
    if declared != journal_new:
        raise ManualRecoveryError("reapply_file_set_mismatch")


def retention_days(environ: Mapping[str, str] | None = None,
                   override: float | None = None) -> float:
    if override is not None:
        days = float(override)
    else:
        env = os.environ if environ is None else environ
        raw = str(env.get(ENV_RETENTION_DAYS, "") or "").strip()
        days = float(raw) if raw else DEFAULT_RETENTION_DAYS
    if days < 0:
        raise ManualRecoveryError("retention_days_negative")
    return days


def _generation_entry(path: Path, *, kind: str, journal: dict | None,
                      now: float, days: float) -> dict:
    meta = {}
    meta_path = path / "generation.json"
    if meta_path.is_file():
        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            meta = {"unreadable": True}
    phase = str(meta.get("phase") or
                (journal or {}).get("phase", ""))
    settled_at = meta.get("settled_at")
    if settled_at is None and kind == "current" and journal:
        settled_at = journal.get("settled_at")
    archived_at = meta.get("archived_at")
    basis = settled_at or archived_at
    age_days = ((now - float(basis)) / 86400.0
                if isinstance(basis, (int, float)) else None)
    entry = {"path": str(path), "kind": kind, "phase": phase,
             "from_version": meta.get("from_version")
             or (journal or {}).get("from_version", ""),
             "to_version": meta.get("to_version")
             or (journal or {}).get("to_version", ""),
             "settled_at": settled_at, "archived_at": archived_at,
             "age_days": age_days}
    # 削除可否: 整理できるのは保持期間超過のarchive旧世代だけ。
    if kind == "current":
        if journal is not None and journal["phase"] in PENDING_PHASES:
            entry["deletable"] = False
            entry["refusal"] = "current_recovery_material"
        elif journal is not None \
                and journal["phase"] in SETTLED_PHASES:
            entry["deletable"] = False
            entry["refusal"] = "latest_settled_snapshot"
        else:
            entry["deletable"] = False
            entry["refusal"] = "journal_state_unknown"
    elif meta.get("unreadable") or phase not in SETTLED_PHASES:
        entry["deletable"] = False
        entry["refusal"] = "generation_state_unknown"
    elif age_days is None:
        entry["deletable"] = False
        entry["refusal"] = "generation_age_unknown"
    elif age_days <= days:
        entry["deletable"] = False
        entry["refusal"] = "within_retention"
    else:
        entry["deletable"] = True
        entry["refusal"] = ""
    return entry


def snapshot_retention(install_dir: str, *, journal_file: str = "",
                       backup_dir: str = "",
                       retention_days_override: float | None = None,
                       now: float | None = None,
                       environ: Mapping[str, str] | None = None,
                       ) -> dict:
    """スナップショット世代一覧と削除可否（読み取り専用）。"""
    days = retention_days(environ, retention_days_override)
    moment = time.time() if now is None else now
    journal_path, backup_path = journal_paths(
        install_dir, journal_file, backup_dir, environ)
    journal = None
    journal_error = ""
    try:
        journal = read_journal(journal_path)
    except JournalError as exc:
        journal_error = exc.reason
    _jp, backup_path = _resolve_backup(
        install_dir, journal, journal_file, backup_dir, environ)
    entries = []
    if backup_path.is_dir() and not backup_path.is_symlink():
        entries.append(_generation_entry(
            backup_path, kind="current", journal=journal,
            now=moment, days=days))
    archive_root = archive_dir_for(backup_path)
    if archive_root.is_dir() and not archive_root.is_symlink():
        for child in sorted(archive_root.iterdir()):
            if child.is_dir() and not child.is_symlink() \
                    and not child.name.startswith(".archive-tmp-"):
                entries.append(_generation_entry(
                    child, kind="archive", journal=None,
                    now=moment, days=days))
    return {"retention_days": days, "now": moment,
            "journal_file": str(journal_path),
            "journal_error": journal_error,
            "backup_dir": str(backup_path),
            "archive_dir": str(archive_root),
            "snapshots": entries,
            "deletable": [e["path"] for e in entries
                          if e["deletable"]]}


def cleanup_expired_snapshots(
        install_dir: str, *, confirm: str, actor: str, reason: str,
        journal_file: str = "", backup_dir: str = "",
        retention_days_override: float | None = None,
        now: float | None = None,
        environ: Mapping[str, str] | None = None) -> dict:
    """保持期間超過のarchive旧世代だけを記録付きで削除する。

    confirm は "cleanup_expired" との完全一致、actor・reason
    必須。現行回復材料・確定済み最新世代・期間内世代は一覧に
    残り、削除対象へ入らない。削除前後を回復ログへ記録し、
    記録できない場合は何も消さない。
    """
    if confirm != "cleanup_expired":
        raise ManualRecoveryError("confirmation_mismatch")
    if not str(actor).strip():
        raise ManualRecoveryError("actor_required")
    if not str(reason).strip():
        raise ManualRecoveryError("reason_required")
    report = snapshot_retention(
        install_dir, journal_file=journal_file,
        backup_dir=backup_dir,
        retention_days_override=retention_days_override,
        now=now, environ=environ)
    log_path = recovery_log_path(install_dir, journal_file, environ)
    intent = append_recovery_record(log_path, {
        "event": "snapshot_cleanup.intent", "actor": str(actor),
        "reason": str(reason),
        "retention_days": report["retention_days"],
        "targets": report["deletable"],
        "refused": [{"path": e["path"], "refusal": e["refusal"]}
                    for e in report["snapshots"]
                    if not e["deletable"]]})
    deleted, failed = [], []
    archive_root = Path(report["archive_dir"]).resolve()
    for target in report["deletable"]:
        path = Path(target)
        # archive配下の実dirだけを消す（symlink・逸脱は拒否）。
        if path.is_symlink() or not path.is_dir() \
                or path.resolve().parent != archive_root:
            failed.append({"path": target,
                           "error": "unsafe_snapshot_path"})
            continue
        try:
            shutil.rmtree(path)
            deleted.append(target)
        except OSError as exc:
            failed.append({"path": target,
                           "error": type(exc).__name__})
    record = append_recovery_record(log_path, {
        "event": "snapshot_cleanup.outcome",
        "intent_record_id": intent["record_id"],
        "actor": str(actor), "deleted": deleted, "failed": failed})
    # 保持整理を注意通知として保留へ記録する（第319波）。
    # 削除が実際に起きた時だけ通知し、空整理では鳴らさない。
    notification = {"recorded": False, "suppressed": False}
    if deleted:
        try:
            journal = None
            try:
                journal = read_journal(
                    Path(report["journal_file"]))
            except JournalError:
                journal = None
            notification = manual_notify.record_event(
                install_dir, "snapshot_cleanup",
                from_version=str((journal or {}).get(
                    "from_version", "")),
                to_version=str((journal or {}).get(
                    "to_version", "")),
                diagnosis_ref=manual_notify.diagnosis_hash({
                    "deleted": sorted(
                        Path(d).name for d in deleted),
                    "retention_days": report["retention_days"]}),
                now=now, journal_file=journal_file,
                environ=environ)
        except Exception as exc:
            notification = {"recorded": False, "suppressed": False,
                            "error": type(exc).__name__}
    return {"action": "cleanup_expired",
            "notification": notification,
            "retention_days": report["retention_days"],
            "deleted": deleted, "failed": failed,
            "refused": [{"path": e["path"],
                         "refusal": e["refusal"]}
                        for e in report["snapshots"]
                        if not e["deletable"]],
            "intent_record_id": intent["record_id"],
            "outcome_record_id": record["record_id"],
            "recovery_log": str(log_path)}


__all__ = [
    "CHOICES", "CHOICE_CONTINUE_MANUAL", "CHOICE_REAPPLY_NEW",
    "CHOICE_RESTORE_OLD", "DEFAULT_RETENTION_DAYS",
    "ENV_RETENTION_DAYS", "ManualRecoveryError",
    "append_recovery_record", "cleanup_expired_snapshots",
    "diagnose", "execute_choice", "recovery_log_path",
    "retention_days", "snapshot_retention",
]
