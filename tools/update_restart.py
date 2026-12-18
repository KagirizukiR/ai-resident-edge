"""更新適用後の再起動を常駐入口へ接続する監督プロセス（配布対象）。

責務: Edge常駐入口（tools.run_service）を子プロセスとして所有し、
署名付き更新パッケージの適用を「停止 → 適用 → 新プロセス起動 →
heartbeat health確認 → 失敗時ロールバック＋旧版再起動」の一連の
実プロセス操作として実行することだけを持つ。パッケージ検証・
ファイル置換・ロールバック判定そのものは edge.update_apply /
edge.update に委ね、ここでは再実装しない。

流れ（apply_update_and_restart）:
1. カナリア外・検証不合格（署名/期限/版/ハッシュ）は子プロセスへ
   一切触らず refused を返す（稼働中サービスを止めない）。
2. 子プロセスを SIGTERM で安全停止し、exit code を記録する。
   猶予内に終わらなければ SIGKILL する。
3. apply_package() の health_check として新ファイルを読み込んだ
   子プロセスを実際に起動し、heartbeat（pid一致・起動後時刻）を
   待つ。healthが通ればその子プロセスがそのまま新版の常駐になる。
4. health失敗なら apply_package() がファイルを旧版へ復旧した後、
   旧版の子プロセスを再起動して heartbeat まで確認する。

子プロセス起動は固定argv（shellなし）だけを行い、ネットワーク
送信能力は持たない。subprocess 利用は checks/egress_scan.py の
許可リストに理由付きで明示する。

CLI（systemd等から呼ばれる監督入口）:

    python3 -m tools.update_restart --config /etc/ai-resident/edge-config.toml \
        --install-dir /opt/ai-resident --package-dir /var/lib/ai-resident/update \
        --tenant-id <tenant> --canary-tenant <tenant> \
        --current-version 1.0.0 --verify-public-key-env AI_RESIDENT_VERIFY_PUBLIC_KEY \
        --heartbeat-file /var/lib/ai-resident/edge-heartbeat.json

--package-dir 省略時は通常の監督（子プロセス起動＋シグナル転送）
だけを行う。--once は更新フロー後に子プロセスを止めて結果JSONを
出して終了する（導入確認・実測用）。

更新途中死ジャーナル（edge.update_journal）: 適用開始前に旧一式
スナップショットと適用中ジャーナルが永続化される。監督入口は子
プロセス起動前に未確定ジャーナルを判定し、新版一式が揃っていれば
health実起動で新版確定（不成立なら旧版へ復旧）、旧版一式なら旧版
確定、旧・新混在ならスナップショットから旧版へ復旧する。どちら
でもない状態（VERSION・ファイルhashが旧・新どちらとも一致しない、
ジャーナル/スナップショット破損）では設置ファイルへ触れず子も
起動せず manual_required で非0終了する。その際、通知接続入口
（edge.manual_notify、第319波）へ最小payload（状態区分・版・
時刻・診断参照hashだけ）の保留記録を残す。常駐子の次回起動時に
既存Edge事象報告経由でCoreの通知経路（webhook配送・第二連絡先
routing）へ渡り、同一状態の再記録は再通知間隔で抑制される。

配布経路（tools.update_distribution）: --distribution-source-dir
または環境変数 AI_RESIDENT_UPDATE_SOURCE_DIR を設定すると、起動時
と --update-poll-seconds 周期で配布元を確認し、新しい署名付き
パッケージがあれば取得→検証→カナリア適用→再起動まで進める。
未設定（空）なら通常監督だけを行い、従来の直接起動と等価になる。
これが systemd unit の切替点（EnvironmentFile で切り替える）。
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Iterable, Mapping
from pathlib import Path

import edge.manual_notify as manual_notify
from edge.update import UpdateManager
from edge.update_apply import apply_package, load_package
from edge.update_lock import ENV_OFFLINE_DEPS_DIR, judge_lock_change
from edge.update_venv import (VenvError, cleanup_after_confirm_new,
                              ensure_new, ensure_old, plan_from_journal)
from edge.update_journal import (JournalError, classify_install,
                                 cleanup_stale_update_temps,
                                 journal_paths, pending_journal,
                                 read_journal, reserved_package_paths,
                                 restore_snapshot, settle_journal,
                                 verify_snapshot, write_journal)

LogFn = object  # Callable[[dict], None]（型注釈の簡略化）

# health確認の既定待ち時間（秒）。顧客VM導入通し実測（B246）で
# 冷間起動のheartbeatまで24.6〜31.9秒、子kill復帰32.6〜38.0秒を
# 観測した。旧既定15秒では遅いVMで正常な新版がhealth失敗扱いになり
# 署名付き更新がロールバック＋already_attemptedで詰まるため、
# 実測上限の約3倍の120秒を既定とする。systemd unit雛形にも
# --health-timeout-seconds 120 を明記し、両方で一致させる。
DEFAULT_HEALTH_TIMEOUT_SECONDS = 120.0


def _stdout_log(payload: dict) -> None:
    print(json.dumps(payload, ensure_ascii=False), flush=True)


def child_environ(environ: Mapping[str, str] | None = None) -> dict:
    """子プロセスへ渡す環境。PYTHONPATHの相対entryを絶対化する。

    監督は子を install_dir 等、監督自身と異なるcwdで起動しうるため、
    相対entryのPYTHONPATH（例: ``../ai-resident-shared``）をそのまま
    継承すると子のcwd基準で解決され、依存が見つからず子が起動直後に
    落ちる。相対entryは監督自身のcwd基準で絶対化してから渡す
    （空entryは監督のcwdを指すものとして扱う）。PYTHONPATH未設定は
    未設定のままにする。
    """
    env = dict(os.environ if environ is None else environ)
    raw = env.get("PYTHONPATH")
    if raw:
        entries = []
        for entry in raw.split(os.pathsep):
            entries.append(str(Path(entry or ".").expanduser().resolve()))
        env["PYTHONPATH"] = os.pathsep.join(entries)
    return env


class ServiceProcess:
    """常駐入口の子プロセス1つの所有者。起動・停止・healthだけを持つ。

    子へ渡す環境は起動のたびに child_environ() で正規化する
    （environ未指定なら監督の環境を継承しつつ、PYTHONPATHの
    相対entryだけを監督cwd基準で絶対化する）。呼び出し側が
    正規化を忘れても、子のcwdが変わるだけで依存解決が壊れる
    ことはない。
    """

    def __init__(self, argv: list[str], *, cwd: str = "",
                 environ: Mapping[str, str] | None = None,
                 log=None, stdout=None) -> None:
        if not argv:
            raise ValueError("argv must not be empty")
        self.argv = [str(a) for a in argv]
        self.cwd = cwd or None
        self._environ = dict(environ) if environ is not None else None
        self._log = log or _stdout_log
        self._stdout = stdout
        self._proc: subprocess.Popen | None = None
        self.started_at = 0.0
        self.last_exit_code: int | None = None

    @property
    def pid(self) -> int | None:
        return self._proc.pid if self._proc is not None else None

    @property
    def running(self) -> bool:
        return self._proc is not None and self._proc.poll() is None

    def reaped_exit_code(self) -> int | None:
        """子が終了していればexit codeを記録して返す（稼働中はNone）。

        running の poll だけでは last_exit_code が更新されず、子が
        SIGKILL等で死んでも監督入口が0で終了して systemd の
        Restart=on-failure が発火しなかった（B224実測）。監督終了
        コード判定は必ずこの経路を通す。
        """
        if self._proc is None:
            return self.last_exit_code
        code = self._proc.poll()
        if code is not None:
            self.last_exit_code = code
        return code

    def start(self) -> int:
        if self.running:
            return self._proc.pid
        self.started_at = time.time()
        self._proc = subprocess.Popen(
            self.argv, cwd=self.cwd, env=child_environ(self._environ),
            stdin=subprocess.DEVNULL, stdout=self._stdout)
        self._log({"event": "update_restart.child_start",
                   "pid": self._proc.pid, "at": self.started_at})
        return self._proc.pid

    def stop(self, timeout_seconds: float = 10.0) -> int | None:
        """SIGTERMで安全停止しexit codeを返す。未起動ならNone。"""
        if self._proc is None:
            return None
        proc = self._proc
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
            try:
                proc.wait(timeout=timeout_seconds)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=timeout_seconds)
        self.last_exit_code = proc.returncode
        self._proc = None
        self._log({"event": "update_restart.child_stop",
                   "pid": proc.pid, "exit_code": proc.returncode,
                   "at": time.time()})
        return proc.returncode

    def wait_healthy(
            self, heartbeat_file: str = "",
            timeout_seconds: float = DEFAULT_HEALTH_TIMEOUT_SECONDS,
    ) -> bool:
        """子プロセス生存＋heartbeat（pid一致・起動後）を待つ。

        heartbeat_file が空なら、猶予時間の間プロセスが生きている
        ことだけを確認する。途中でexitしたら即座に偽を返す。
        期限はポーリング上限であり既定は正本
        DEFAULT_HEALTH_TIMEOUT_SECONDS（120秒）。条件成立で即座に
        真、子exitで即座に偽を返すため、期限を延ばしても正常系・
        真の起動失敗検出は遅くならない。短い固定期限を別に置くと
        負荷下の遅い起動をhealth失敗と誤判定する（C264真因）ため、
        呼び出し側も含め数値リテラルで上書きしない。
        """
        deadline = time.time() + timeout_seconds
        grace_until = min(deadline, self.started_at + 0.5)
        while True:
            if not self.running:
                if self._proc is not None:
                    self.last_exit_code = self._proc.returncode
                return False
            now = time.time()
            if heartbeat_file:
                try:
                    payload = json.loads(
                        Path(heartbeat_file).expanduser()
                        .read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    payload = None
                if (isinstance(payload, dict)
                        and payload.get("pid") == self.pid
                        and float(payload.get("at", 0))
                        >= self.started_at - 1.0):
                    return True
            elif now >= grace_until:
                return True
            if now >= deadline:
                return False
            time.sleep(0.05)


def apply_update_and_restart(
        service: ServiceProcess, install_dir: str, *,
        tenant_id: str, canary_tenants: Iterable[str], manifest: dict,
        files: dict[str, bytes], manager: UpdateManager, now: float,
        heartbeat_file: str = "",
        health_timeout_seconds: float = DEFAULT_HEALTH_TIMEOUT_SECONDS,
        stop_timeout_seconds: float = 10.0,
        journal_file: str = "", backup_dir: str = "",
        offline_deps_dir: str = "", venv_dir: str = "",
        venv_timeout_seconds: float | None = None) -> dict:
    """更新適用と実プロセス再起動を一連で実行する。

    戻り値 action: applied（新版子プロセス稼働中）/
    rollback（旧版へ復旧し旧版子プロセス再起動済み）/
    refused（子プロセスへ触っていない）。
    """
    canary = set(canary_tenants)
    if tenant_id not in canary:
        return {"action": "refused", "reason": "not_canary",
                "tenant_id": tenant_id,
                "version": manager.current_version,
                "child_pid": service.pid, "child_touched": False}
    verdict = manager.verify_package(manifest, files, now)
    if not verdict.ok:
        return {"action": "refused", "reason": verdict.reason,
                "tenant_id": tenant_id,
                "version": manager.current_version,
                "child_pid": service.pid, "child_touched": False}
    # 予約パスと未確定ジャーナルは子プロセスを止める前に拒否する
    # （稼働中サービスを止めず、回復材料も上書きしない）。
    reserved = reserved_package_paths(files)
    if reserved:
        return {"action": "refused",
                "reason": f"reserved_package_path:{reserved[0]}",
                "tenant_id": tenant_id,
                "version": manager.current_version,
                "child_pid": service.pid, "child_touched": False}
    journal_path, backup_path = journal_paths(
        install_dir, journal_file, backup_dir)
    try:
        pending = pending_journal(journal_path)
    except JournalError:
        pending = {"phase": "unreadable"}
    if pending is not None:
        return {"action": "refused",
                "reason": "journal_recovery_pending",
                "tenant_id": tenant_id,
                "version": manager.current_version,
                "child_pid": service.pid, "child_touched": False}
    # lock変更判定も子停止前に行う（第322波）。判定不能は稼働中
    # サービスを止めずにfail-closedで拒否する。束整合済みの
    # lock変更版（reinstall_required）は子停止後に
    # edge.update_venv の再導入経路を通して適用する（第323波）。
    lock_judgment = judge_lock_change(
        install_dir, files, offline_deps_dir=offline_deps_dir)
    if lock_judgment["action"] == "refused":
        return {"action": "refused", "reason": lock_judgment["reason"],
                "tenant_id": tenant_id,
                "version": manager.current_version,
                "child_pid": service.pid, "child_touched": False,
                "lock_judgment": lock_judgment}

    old_pid = service.pid
    old_exit = service.stop(timeout_seconds=stop_timeout_seconds)

    def _health_check() -> bool:
        # 新ファイルで子プロセスを実際に起動して確認する。
        # 失敗時はここで止めてからFalseを返し、apply_package側の
        # ファイル復旧と競合させない。
        service.start()
        healthy = service.wait_healthy(
            heartbeat_file, timeout_seconds=health_timeout_seconds)
        if not healthy:
            service.stop(timeout_seconds=stop_timeout_seconds)
        return healthy

    try:
        result = apply_package(
            install_dir, tenant_id=tenant_id, canary_tenants=canary,
            manifest=manifest, files=files, manager=manager, now=now,
            health_check=_health_check,
            journal_file=str(journal_path),
            backup_dir=str(backup_path),
            offline_deps_dir=offline_deps_dir,
            venv_dir=venv_dir,
            venv_timeout_seconds=venv_timeout_seconds)
    except Exception:
        # apply_packageは例外時もファイルを復旧済み。旧版で再起動
        # してから例外を伝える（サービスを止めたままにしない）。
        if not service.running:
            service.start()
            service.wait_healthy(
                heartbeat_file, timeout_seconds=health_timeout_seconds)
        raise

    result = dict(result)
    result["old_child_pid"] = old_pid
    result["old_child_exit_code"] = old_exit
    result["child_touched"] = True
    if result["action"] == "applied":
        result["new_child_pid"] = service.pid
        result["child_running"] = service.running
        return result
    # rollback / 適用後refused: 旧版ファイルで再起動し直す。
    service.start()
    restarted_healthy = service.wait_healthy(
        heartbeat_file, timeout_seconds=health_timeout_seconds)
    result["new_child_pid"] = service.pid
    result["child_running"] = service.running
    result["old_version_restarted_healthy"] = restarted_healthy
    return result


def recover_pending_update(
        service: ServiceProcess, install_dir: str, *,
        journal_file: str = "", backup_dir: str = "",
        heartbeat_file: str = "",
        health_timeout_seconds: float = DEFAULT_HEALTH_TIMEOUT_SECONDS,
        stop_timeout_seconds: float = 10.0, log=None) -> dict:
    """起動時回復: 未確定ジャーナルを旧/新どちらか一方へ確定する。

    子プロセス起動前に呼ぶこと。戻り値 action:
    - noop_no_journal / noop_journal_settled: 回復不要（子は未起動。
      呼び出し側が通常起動する）。
    - confirmed_new_recovered: 新版一式＋health成立で新版確定
      （子は新版で稼働中）。
    - confirmed_old_recovered: 旧版一式で旧版確定（子は旧版で
      起動済み。healthy はそのhealth結果）。
    - recovered_old_from_backup: 新版health不成立または旧・新
      混在からスナップショットで旧版へ復旧し旧版確定（子は旧版で
      起動済み）。
    - manual_required: 旧・新どちらでもない状態。設置ファイルへ
      一切触れず子も起動していない。運用者の手動判断が要る。
    """
    log = log or _stdout_log
    journal_path, backup_path = journal_paths(
        install_dir, journal_file, backup_dir)

    def _notify_manual(reason: str, journal: dict | None,
                       classified_state: str = "") -> dict:
        """manual_required発生を通知保留へ記録する（第319波）。

        最小payload（状態区分・版・時刻・診断参照hashだけ）を
        設置先へ残し、常駐子の次回起動時に既存Edge事象報告
        経由でCoreの通知経路へ渡す。同一状態の再記録は再通知
        間隔で抑制される。記録失敗でmanual_required自体は
        変えず、失敗を結果へ可視化する。
        """
        try:
            ref = manual_notify.diagnosis_hash({
                "reason": reason,
                "from_version": (journal or {}).get(
                    "from_version", ""),
                "to_version": (journal or {}).get("to_version", ""),
                "install_state": classified_state,
                "manifest_signature": (journal or {}).get(
                    "manifest_signature", "")})
            return manual_notify.record_event(
                install_dir, "manual_required",
                from_version=str((journal or {}).get(
                    "from_version", "")),
                to_version=str((journal or {}).get("to_version", "")),
                diagnosis_ref=ref, journal_file=journal_file)
        except Exception as exc:  # 記録失敗で回復判定を変えない
            return {"recorded": False, "suppressed": False,
                    "error": type(exc).__name__}

    try:
        journal = read_journal(journal_path)
    except JournalError as exc:
        result = {"action": "manual_required", "reason": exc.reason,
                  "journal_file": str(journal_path),
                  "child_started": False, "files_touched": False,
                  "notification": _notify_manual(exc.reason, None)}
        log({"event": "update_restart.journal_recovery", **result})
        return result
    if journal is None:
        return {"action": "noop_no_journal",
                "journal_file": str(journal_path)}
    if journal["phase"] not in ("applying", "manual_required"):
        # 確定済みでもvenv掃除（prev削除等）の途中で死んだ場合は
        # ここで掃除だけを完了させる（第323波）。掃除不能な状態は
        # 子を起動せずmanual_requiredとして可視化する。
        try:
            settled_plan = plan_from_journal(journal)
            if settled_plan is not None:
                if journal["phase"] in (
                        "confirmed_new", "confirmed_new_recovered",
                        "manual_recovered_new"):
                    cleanup_after_confirm_new(settled_plan)
                else:
                    ensure_old(settled_plan)
        except VenvError as exc:
            result = {"action": "manual_required",
                      "reason": exc.reason,
                      "journal_file": str(journal_path),
                      "journal_phase": journal["phase"],
                      "child_started": False, "files_touched": False,
                      "notification": _notify_manual(
                          exc.reason, journal)}
            log({"event": "update_restart.journal_recovery",
                 **result})
            return result
        return {"action": "noop_journal_settled",
                "journal_phase": journal["phase"],
                "version": journal["to_version"]
                if journal["phase"] in (
                    "confirmed_new", "confirmed_new_recovered",
                    "manual_recovered_new")
                else journal["from_version"],
                "journal_file": str(journal_path)}
    # ジャーナル記載のbackup_dirは記録時点の置き場。引数・環境変数
    # で明示された置き場があればそちらを正とし、無ければ記録を
    # 使う（設置先を移設しても回復材料を追える）。
    if (not backup_dir
            and not os.environ.get("AI_RESIDENT_UPDATE_BACKUP_DIR")
            and journal.get("backup_dir")):
        backup_path = Path(str(journal["backup_dir"])).expanduser()
    classified = classify_install(install_dir, journal)
    base = {"from_version": journal["from_version"],
            "to_version": journal["to_version"],
            "journal_file": str(journal_path),
            "install_state": classified["state"]}
    if classified["state"] == "manual":
        settle_journal(journal_path, journal, "manual_required",
                       outcome=classified["reason"])
        result = {**base, "action": "manual_required",
                  "reason": classified["reason"],
                  "version": classified["version"],
                  "child_started": False, "files_touched": False,
                  "notification": _notify_manual(
                      classified["reason"], journal,
                      classified["state"])}
        log({"event": "update_restart.journal_recovery", **result})
        return result
    # venv再導入記録（第323波）。記録が壊れている場合は設置物・
    # venvへ触れずmanual_requiredにする。
    try:
        venv_plan = plan_from_journal(journal)
    except VenvError as exc:
        settle_journal(journal_path, journal, "manual_required",
                       outcome=exc.reason)
        result = {**base, "action": "manual_required",
                  "reason": exc.reason,
                  "version": classified["version"],
                  "child_started": False, "files_touched": False,
                  "notification": _notify_manual(
                      exc.reason, journal, classified["state"])}
        log({"event": "update_restart.journal_recovery", **result})
        return result
    venv_record_state = str(
        (journal.get("venv") or {}).get("state", ""))

    def _venv_manual(exc: VenvError) -> dict:
        settle_journal(journal_path, journal, "manual_required",
                       outcome=exc.reason)
        result = {**base, "action": "manual_required",
                  "reason": exc.reason,
                  "version": classified["version"],
                  "child_started": False, "files_touched": False,
                  "notification": _notify_manual(
                      exc.reason, journal, classified["state"])}
        log({"event": "update_restart.journal_recovery", **result})
        return result

    snapshot_reason = verify_snapshot(backup_path, journal)
    if snapshot_reason and classified["state"] != "old_complete":
        # 旧版へ戻す材料が壊れている状態で新版を起動・混在を
        # 触らない。旧版一式が揃っている場合だけは復旧材料なしで
        # 旧版確定できる。
        settle_journal(journal_path, journal, "manual_required",
                       outcome=snapshot_reason)
        result = {**base, "action": "manual_required",
                  "reason": snapshot_reason,
                  "version": classified["version"],
                  "child_started": False, "files_touched": False,
                  "notification": _notify_manual(
                      snapshot_reason, journal, classified["state"])}
        log({"event": "update_restart.journal_recovery", **result})
        return result

    def _start_and_probe() -> bool:
        service.start()
        return service.wait_healthy(
            heartbeat_file, timeout_seconds=health_timeout_seconds)

    if classified["state"] == "new_complete" \
            and venv_record_state != "rollback_started":
        # swap途中死でも新venvを現行へ確定してからhealthを見る。
        # rollback_started記録済みなら旧方向へ確定する（下の
        # 復旧経路）。health判定を回復で反転させないためである。
        if venv_plan is not None:
            try:
                ensure_new(venv_plan)
            except VenvError as exc:
                return _venv_manual(exc)
        healthy = _start_and_probe()
        if healthy:
            cleanup_stale_update_temps(install_dir, journal)
            if venv_plan is not None:
                journal["venv"] = venv_plan.journal_record(
                    "confirmed_new")
            settle_journal(journal_path, journal,
                           "confirmed_new_recovered",
                           outcome="health_ok")
            result = {**base, "action": "confirmed_new_recovered",
                      "version": journal["to_version"],
                      "healthy": True, "child_started": True,
                      "child_pid": service.pid,
                      "files_touched": False}
            if venv_plan is not None:
                result["venv_reinstalled"] = True
                try:
                    cleanup_after_confirm_new(venv_plan)
                except VenvError as exc:
                    result["venv_cleanup_error"] = exc.reason
            log({"event": "update_restart.journal_recovery",
                 **result})
            return result
        service.stop(timeout_seconds=stop_timeout_seconds)
        if venv_plan is not None:
            journal["venv"] = venv_plan.journal_record(
                "rollback_started")
            write_journal(journal_path, journal)
    if classified["state"] == "old_complete":
        # staging構築・swap途中死では旧venvへ確定し直してから
        # 旧版子を起動する（staging残骸もここで掃除する）。
        if venv_plan is not None:
            try:
                ensure_old(venv_plan)
            except VenvError as exc:
                return _venv_manual(exc)
            journal["venv"] = venv_plan.journal_record(
                "rolled_back_old")
        cleanup_stale_update_temps(install_dir, journal)
        healthy = _start_and_probe()
        settle_journal(journal_path, journal,
                       "confirmed_old_recovered",
                       outcome="health_ok" if healthy
                       else "health_failed_old_state")
        result = {**base, "action": "confirmed_old_recovered",
                  "version": journal["from_version"],
                  "healthy": healthy, "child_started": True,
                  "child_pid": service.pid, "files_touched": False}
        log({"event": "update_restart.journal_recovery", **result})
        return result
    # partial（置換途中死）・新版health不成立・rollback途中死:
    # 検証済みスナップショットから旧版へ戻し、venvも旧venvへ
    # 確定してから旧版子を起動する。
    restore_snapshot(install_dir, journal, backup_path)
    if venv_plan is not None:
        try:
            ensure_old(venv_plan)
        except VenvError as exc:
            return _venv_manual(exc)
        journal["venv"] = venv_plan.journal_record("rolled_back_old")
    healthy = _start_and_probe()
    settle_journal(journal_path, journal,
                   "recovered_old_from_backup",
                   outcome="health_ok" if healthy
                   else "health_failed_after_restore")
    result = {**base, "action": "recovered_old_from_backup",
              "version": journal["from_version"],
              "healthy": healthy, "child_started": True,
              "child_pid": service.pid, "files_touched": True}
    log({"event": "update_restart.journal_recovery", **result})
    return result


def supervisor_exit_code(child_exit_code: int | None) -> int:
    """子の異常終了を監督入口の非0終了へ写す。

    子が0で自発終了した場合も常駐が消えた事実は異常であり、0を
    返すと Restart=on-failure が発火せず無言で停止したままになる。
    シグナル死（負値）は 128+signal へ写す。
    """
    if child_exit_code is None or child_exit_code == 0:
        return 1
    if child_exit_code < 0:
        return 128 + abs(child_exit_code)
    return int(child_exit_code)


def edge_service_argv(config: str, heartbeat_file: str = "",
                      install_dir: str = "") -> list[str]:
    """常駐入口（tools.run_service）への固定argv。

    設置先venv（``<install>/.venv/bin/python``）があれば子は
    そのpythonで起動する。lock変更版のvenv swap後は同じパスが
    新venvを指すため、監督プロセスを再起動しなくても新版子は
    新依存で起動し、ロールバック後は旧依存へ戻る（第323波）。
    venvが無い開発環境では監督自身のpythonを使う。
    """
    python = sys.executable
    if install_dir:
        candidate = (Path(install_dir).expanduser()
                     / ".venv" / "bin" / "python")
        if candidate.exists():
            python = str(candidate)
    argv = [python, "-m", "tools.run_service",
            "--role", "edge", "--config", config]
    if heartbeat_file:
        argv += ["--heartbeat-file", heartbeat_file]
    return argv


def _public_key_from_env(env_name: str,
                         environ: Mapping[str, str]) -> str:
    value = str(environ.get(env_name, "") or "").strip()
    if not value:
        raise ValueError(
            f"environment variable is not set: {env_name}")
    return value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="更新適用＋再起動の監督入口（Edge常駐入口を子プロセス所有）")
    parser.add_argument("--config", required=True)
    parser.add_argument("--install-dir", default=".")
    parser.add_argument("--package-dir", default="",
                        help="更新パッケージdir。省略時は監督のみ")
    parser.add_argument("--distribution-source-dir", default="",
                        help="配布元dir。省略時は環境変数"
                             " AI_RESIDENT_UPDATE_SOURCE_DIR。"
                             "未設定なら配布経路は無効（監督のみ）")
    parser.add_argument("--distribution-staging-dir", default="",
                        help="取得パッケージのstaging dir")
    parser.add_argument("--update-poll-seconds", type=float, default=0.0,
                        help="配布元確認周期（秒）。0なら起動時のみ")
    parser.add_argument("--tenant-id", default="")
    parser.add_argument("--canary-tenant", action="append", default=[])
    parser.add_argument("--current-version", default="")
    parser.add_argument("--verify-public-key-env", default="",
                        help="検証用公開鍵を持つ環境変数名（値は出さない）")
    parser.add_argument("--heartbeat-file", default="")
    parser.add_argument(
        "--update-journal-file", default="",
        help="更新途中死ジャーナルの置き場。省略時は環境変数"
             " AI_RESIDENT_UPDATE_JOURNAL_FILE、無ければ設置先直下"
             " .update-journal.json")
    parser.add_argument(
        "--update-backup-dir", default="",
        help="更新前スナップショットの置き場。省略時は環境変数"
             " AI_RESIDENT_UPDATE_BACKUP_DIR、無ければ設置先直下"
             " .update-backup")
    parser.add_argument(
        "--health-timeout-seconds", type=float,
        default=DEFAULT_HEALTH_TIMEOUT_SECONDS,
        help="新版子プロセスのheartbeat health確認待ち（秒）。"
             "既定120秒（冷間起動実測24.6〜31.9秒のため、"
             "短くすると遅いVMで正常な更新がロールバックする）")
    parser.add_argument(
        "--offline-deps-dir", default="",
        help="lock変更判定に使うオフライン依存束の展開先"
             "（wheelhouseを含むdir）。省略時は環境変数"
             " AI_RESIDENT_UPDATE_OFFLINE_DEPS_DIR")
    parser.add_argument(
        "--venv-dir", default="",
        help="lock変更版のvenv再導入対象。省略時は環境変数"
             " AI_RESIDENT_UPDATE_VENV_DIR、無ければ設置先直下 .venv")
    parser.add_argument(
        "--venv-timeout-seconds", type=float, default=None,
        help="venv再導入（staging構築）の上限秒。省略時は環境変数"
             " AI_RESIDENT_UPDATE_VENV_TIMEOUT_SECONDS、無ければ1800")
    parser.add_argument("--stop-timeout-seconds", type=float, default=10.0)
    parser.add_argument("--once", action="store_true",
                        help="更新フロー後に子プロセスを止めて結果を出す")
    args = parser.parse_args(argv)

    # 通知保留の置き場を子へ明示する（第319波）。子は起動・稼働
    # 時に保留分を既存Edge事象報告へ預ける。
    os.environ[manual_notify.ENV_NOTIFICATION_FILE] = str(
        manual_notify.notification_path(
            args.install_dir, args.update_journal_file))
    service = ServiceProcess(
        edge_service_argv(args.config, args.heartbeat_file,
                          args.install_dir),
        cwd=args.install_dir)
    result: dict = {"action": "supervise_only"}
    # 停止シグナルは子起動・更新確認より前に受ける。登録が遅いと
    # 起動直後の systemctl stop で監督だけが即死し、KillMode=mixed
    # の子が取り残される。
    stopped = {"flag": False}

    def _forward(signum, frame):  # noqa: ARG001
        stopped["flag"] = True

    signal.signal(signal.SIGTERM, _forward)
    signal.signal(signal.SIGINT, _forward)
    # 起動時回復は子プロセス起動より前に行う。未確定ジャーナルが
    # あれば旧/新どちらか一方へ確定してから通常監督へ進み、
    # どちらでもなければ触れずに可視失敗する（手動判断）。
    recovery = recover_pending_update(
        service, args.install_dir,
        journal_file=args.update_journal_file,
        backup_dir=args.update_backup_dir,
        heartbeat_file=args.heartbeat_file,
        health_timeout_seconds=args.health_timeout_seconds,
        stop_timeout_seconds=args.stop_timeout_seconds,
        log=_stdout_log)
    if recovery["action"] == "manual_required":
        _stdout_log({"ok": False,
                     "error": "update_journal_manual_required",
                     "reason": recovery.get("reason", ""),
                     "journal_file": recovery.get("journal_file", ""),
                     "next_step": "python3 -m tools.manual_recovery "
                                  "diagnose --install-dir "
                                  + args.install_dir})
        return 1
    if not service.running:
        service.start()
    try:
        if args.package_dir:
            # 旧版が実際に常駐（heartbeat・シグナルハンドラ設置済み）
            # になってから適用へ進む。起動直後の停止で安全停止経路を
            # 通らない事態を避ける。
            initial_healthy = service.wait_healthy(
                args.heartbeat_file,
                timeout_seconds=args.health_timeout_seconds)
            _stdout_log({"event": "update_restart.initial_health",
                         "healthy": initial_healthy,
                         "pid": service.pid})
            if not (args.tenant_id and args.current_version
                    and args.verify_public_key_env):
                raise ValueError(
                    "--package-dir requires --tenant-id, "
                    "--current-version and --verify-public-key-env")
            manifest, files = load_package(args.package_dir)
            manager = UpdateManager(
                args.current_version,
                _public_key_from_env(args.verify_public_key_env,
                                     os.environ))
            result = apply_update_and_restart(
                service, args.install_dir, tenant_id=args.tenant_id,
                canary_tenants=args.canary_tenant, manifest=manifest,
                files=files, manager=manager, now=time.time(),
                heartbeat_file=args.heartbeat_file,
                health_timeout_seconds=args.health_timeout_seconds,
                stop_timeout_seconds=args.stop_timeout_seconds,
                journal_file=args.update_journal_file,
                backup_dir=args.update_backup_dir,
                offline_deps_dir=args.offline_deps_dir or os.environ.get(
                    ENV_OFFLINE_DEPS_DIR, ""),
                venv_dir=args.venv_dir,
                venv_timeout_seconds=args.venv_timeout_seconds)
            _stdout_log({"event": "update_restart.result", **result})
        # 配布経路: 設定があれば起動時に1回確認する。拒否・
        # パッケージ無しでは子プロセスへ触らず監督を続ける
        # （systemd の Restart ループにしない）。
        from tools.update_distribution import updater_from_env
        updater = updater_from_env(
            service, args.install_dir, environ=os.environ,
            source_dir=args.distribution_source_dir,
            staging_dir=args.distribution_staging_dir,
            tenant_id=args.tenant_id,
            canary_tenants=args.canary_tenant,
            current_version_fallback=args.current_version,
            verify_public_key_env=args.verify_public_key_env,
            heartbeat_file=args.heartbeat_file,
            health_timeout_seconds=args.health_timeout_seconds,
            stop_timeout_seconds=args.stop_timeout_seconds,
            journal_file=args.update_journal_file,
            backup_dir=args.update_backup_dir,
            offline_deps_dir=args.offline_deps_dir,
            log=_stdout_log)
        poll_seconds = args.update_poll_seconds or float(
            os.environ.get("AI_RESIDENT_UPDATE_POLL_SECONDS", "")
            or 0)
        if updater is not None:
            if not args.package_dir:
                initial_healthy = service.wait_healthy(
                    args.heartbeat_file,
                    timeout_seconds=args.health_timeout_seconds)
                _stdout_log(
                    {"event": "update_restart.initial_health",
                     "healthy": initial_healthy, "pid": service.pid})
            result = updater.poll_once()
            _stdout_log({"event": "update_restart.distribution",
                         **result})
        if args.once:
            exit_code = service.stop(
                timeout_seconds=args.stop_timeout_seconds)
            _stdout_log({"event": "update_restart.once_done",
                         "action": result["action"],
                         "child_exit_code": exit_code})
            return 0 if result["action"] in (
                "applied", "supervise_only", "no_package",
                "up_to_date", "already_attempted") else 1
        # 監督継続: SIGTERM/SIGINT（登録済み）を子停止へ写して待つ。
        next_poll = (time.time() + poll_seconds
                     if updater is not None and poll_seconds > 0
                     else None)
        while service.running and not stopped["flag"]:
            if next_poll is not None and time.time() >= next_poll:
                poll_result = updater.poll_once()
                _stdout_log({"event": "update_restart.distribution",
                             **poll_result})
                next_poll = time.time() + poll_seconds
            time.sleep(0.2)
        if stopped["flag"]:
            return int(service.stop(
                timeout_seconds=args.stop_timeout_seconds) or 0)
        # 子の自発終了（正常0・異常・シグナル死すべて）は常駐喪失
        # として非0で返し、systemd Restart=on-failure に復帰させる。
        return supervisor_exit_code(service.reaped_exit_code())
    except (OSError, ValueError) as exc:
        service.stop(timeout_seconds=args.stop_timeout_seconds)
        _stdout_log({"ok": False, "error": type(exc).__name__,
                     "detail": str(exc)})
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
