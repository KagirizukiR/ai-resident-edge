"""edge.update_apply: 署名付き更新パッケージの読込・適用・ロールバック。

顧客VMへ配布する側だけを持つ。manifest の署名・期限・ハッシュ検証は
edge.update.UpdateManager（公開鍵のみ）に委ね、署名関数は import
しない。パッケージ生成（署名）は配布側専用の edge.update_package が
持ち、そちらは顧客配布物に入れない。

適用手順（apply_package）:
1. tenantがカナリア集合に無ければ何も触らず拒否する。
2. UpdateManager.stage() で署名・期限・版・ハッシュを検証する。
3. 対象ファイルの現状（存在有無と内容）と版マーカーを退避する。
4. 旧一式スナップショットと適用中ジャーナルを永続化する
   （edge.update_journal。途中死しても次回起動時に旧/新どちらか
   一方へ確定できる。未確定ジャーナル残存時は上書きせず拒否）。
5. lock変更版（edge.update_lock が reinstall_required）は、
   設置ファイル置換の前に edge.update_venv で staging venv を
   オフライン束から構築し rename で swap する。構築失敗では
   旧venv・旧版のままロールバック確定する（子・データ無傷）。
6. 新ファイルを一時ファイル経由で原子的に置き換える。
7. health_check() が偽・例外なら退避から完全復旧し（lock変更版
   は旧venvへも戻し）、confirm_applied(False) のロールバック
   判定を返す。
8. healthが通れば confirm_applied(True) で版を確定する。
   確定結果はジャーナルへも記録する（記録失敗時は結果へ
   journal_settle_error を載せ、次回起動時回復で確定させる）。
   lock変更版は確定後に旧venv（prev）と marker を掃除する。
"""
from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Callable, Iterable
from pathlib import Path

from .update import UpdateManager
from .update_journal import (JournalError, begin_update, journal_paths,
                             reserved_package_paths, settle_journal,
                             write_journal)
from .update_lock import LOCK_FILENAME, judge_lock_change
from .update_venv import (VenvError, build_staging,
                          cleanup_after_confirm_new, ensure_old,
                          make_plan, swap_to_new, timeout_from_env,
                          validate_current_venv)


VERSION_MARKER = "VERSION"


def _safe_relpath(name: str) -> Path:
    """パッケージ内パスを検証する。絶対パス・親参照・空を拒否する。"""
    rel = Path(str(name))
    if (not str(name) or rel.is_absolute()
            or ".." in rel.parts or str(rel) == "."):
        raise ValueError(f"unsafe package path: {name!r}")
    return rel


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
                  health_check: Callable[[], bool],
                  journal_file: str = "",
                  backup_dir: str = "",
                  offline_deps_dir: str = "",
                  venv_dir: str = "",
                  venv_timeout_seconds: float | None = None,
                  venv_runner=None) -> dict:
    """カナリアtenantへだけ署名付きパッケージを実適用する。

    戻り値 action: applied / rollback / refused。refusedとrollbackでは
    対象ファイルと版マーカーが適用前の状態へ完全に戻る（refusedでは
    最初から触らない）。適用開始前に途中死ジャーナルと旧一式
    スナップショットを永続化し、確定結果をジャーナルへ記録する。
    lock変更版はオフライン束から staging venv を構築して swap
    してからファイルを置換し、health不成立・構築失敗では旧venv
    ＋旧版へ戻す（edge.update_venv、第323波）。
    """
    root = Path(install_dir).expanduser()
    if tenant_id not in set(canary_tenants):
        return {"action": "refused", "reason": "not_canary",
                "tenant_id": tenant_id,
                "version": manager.current_version}
    reserved = reserved_package_paths(files)
    if reserved:
        return {"action": "refused",
                "reason": f"reserved_package_path:{reserved[0]}",
                "tenant_id": tenant_id,
                "version": manager.current_version}
    verdict = manager.stage(manifest, files, now)
    if not verdict.ok:
        return {"action": "refused", "reason": verdict.reason,
                "tenant_id": tenant_id,
                "version": manager.current_version}
    # lock変更判定はジャーナル開始・ファイル置換の前に行う
    # （edge.update_lock）。判定不能はfail-closedで拒否し、
    # 束整合済みのlock変更版だけがvenv再導入経路へ進む。
    lock_judgment = judge_lock_change(
        install_dir, files, offline_deps_dir=offline_deps_dir)
    if lock_judgment["action"] == "refused":
        return {"action": "refused", "reason": lock_judgment["reason"],
                "tenant_id": tenant_id,
                "version": manager.current_version,
                "lock_judgment": lock_judgment}
    venv_plan = None
    if lock_judgment["action"] == "reinstall_required":
        try:
            venv_plan = make_plan(
                install_dir, venv_dir=venv_dir,
                wheelhouse_dir=lock_judgment.get("wheelhouse_dir", ""),
                new_lock=files.get(LOCK_FILENAME, b""),
                to_version=str(manifest["version"]))
            validate_current_venv(venv_plan)
        except VenvError as exc:
            return {"action": "refused", "reason": exc.reason,
                    "tenant_id": tenant_id,
                    "version": manager.current_version,
                    "lock_judgment": lock_judgment}
    names = list(files) + [VERSION_MARKER]
    before = _snapshot(root, names)
    journal_path, backup_path = journal_paths(
        install_dir, journal_file, backup_dir)
    try:
        journal = begin_update(
            install_dir, journal_file=str(journal_path),
            backup_dir=str(backup_path),
            from_version=manager.current_version,
            to_version=str(manifest["version"]),
            tenant_id=tenant_id, manifest=manifest, files=files,
            venv_record=(venv_plan.journal_record("prepared")
                         if venv_plan is not None else None))
    except JournalError as exc:
        # 未確定ジャーナル残存・復旧材料を作れない場合は、設置
        # ファイルへ触れる前に拒否する（回復材料を潰さない）。
        return {"action": "refused", "reason": exc.reason,
                "tenant_id": tenant_id,
                "version": manager.current_version}

    def _venv_state(state: str) -> None:
        journal["venv"] = venv_plan.journal_record(state)
        write_journal(journal_path, journal)

    if venv_plan is not None:
        # staging構築とswapは設置ファイル置換の前。構築失敗では
        # 旧venv・旧版のまま確定し、データへは一切触れない。
        try:
            build_staging(
                venv_plan, files[LOCK_FILENAME],
                timeout_seconds=(venv_timeout_seconds
                                 if venv_timeout_seconds is not None
                                 else timeout_from_env()),
                runner=venv_runner)
            _venv_state("staged")
            swap_to_new(venv_plan)
            _venv_state("swapped")
        except VenvError as exc:
            cleanup_error = ""
            try:
                ensure_old(venv_plan)
            except VenvError as cleanup_exc:
                cleanup_error = cleanup_exc.reason
            decision = manager.confirm_applied(False)
            result = {"action": "rollback", "tenant_id": tenant_id,
                      "version": decision["version"],
                      "rejected_version": decision.get(
                          "rejected_version"),
                      "reason": exc.reason,
                      "venv_reinstall_failed": True,
                      "lock_judgment": lock_judgment}
            if exc.detail:
                result["venv_error_detail"] = exc.detail
            if cleanup_error:
                result["venv_cleanup_error"] = cleanup_error
            journal["venv"] = venv_plan.journal_record(
                "rolled_back_old")
            return _settle(journal_path, journal, "rolled_back_old",
                           result)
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
        if venv_plan is not None:
            try:
                ensure_old(venv_plan)
            except VenvError:
                pass  # 未確定ジャーナルから起動時回復で確定させる
        manager.confirm_applied(False)
        raise
    if not healthy:
        if venv_plan is not None:
            # ロールバック開始を先に記録する。途中killでも起動時
            # 回復が旧方向へ確定でき、新版healthの再試行で
            # 判定が反転しない。
            _venv_state("rollback_started")
        _restore_snapshot(root, before)
        venv_cleanup_error = ""
        if venv_plan is not None:
            try:
                ensure_old(venv_plan)
            except VenvError as exc:
                venv_cleanup_error = exc.reason
        decision = manager.confirm_applied(False)
        result = {"action": "rollback", "tenant_id": tenant_id,
                  "version": decision["version"],
                  "rejected_version": decision.get("rejected_version"),
                  "reason": decision.get("reason",
                                         "health_check_failed")}
        if venv_plan is not None:
            result["venv_rolled_back"] = not venv_cleanup_error
            result["lock_judgment"] = lock_judgment
            if venv_cleanup_error:
                result["venv_cleanup_error"] = venv_cleanup_error
            journal["venv"] = venv_plan.journal_record(
                "rolled_back_old")
        return _settle(journal_path, journal, "rolled_back_old",
                       result)
    decision = manager.confirm_applied(True)
    result = {"action": "applied", "tenant_id": tenant_id,
              "version": decision["version"],
              "previous_version": decision.get("previous_version")}
    if venv_plan is not None:
        result["venv_reinstalled"] = True
        result["lock_judgment"] = lock_judgment
        journal["venv"] = venv_plan.journal_record("confirmed_new")
    settled = _settle(journal_path, journal, "confirmed_new", result)
    if venv_plan is not None:
        # 確定後に旧venv（prev）を消す。途中killで残っても
        # 起動時回復の確定済み掃除で消える。
        try:
            cleanup_after_confirm_new(venv_plan)
        except VenvError as exc:
            settled["venv_cleanup_error"] = exc.reason
    return settled


def _settle(journal_path: Path, journal: dict, phase: str,
            result: dict) -> dict:
    """確定をジャーナルへ記録する。失敗しても適用結果は変えず、
    未確定ジャーナルを残して次回起動時回復で確定させる。"""
    try:
        settle_journal(journal_path, journal, phase,
                       outcome=result["action"])
        result["journal_phase"] = phase
    except OSError as exc:
        result["journal_phase"] = "applying"
        result["journal_settle_error"] = type(exc).__name__
    result["journal_file"] = str(journal_path)
    return result


__all__ = ["VERSION_MARKER", "apply_package", "load_package",
           "save_package"]
