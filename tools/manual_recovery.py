"""manual_required 回復運用入口CLI（配布対象）。

監督入口（tools.update_restart）が manual_required で終了し
続ける状態から、運用者が明示選択で回復するための入口である。

    # 1. 診断（読み取り専用。何も変更しない）
    python3 -m tools.manual_recovery diagnose \
        --install-dir /opt/ai-resident

    # 2. 選択実行（--choice と同じ文字列の --confirm、実施者、
    #    理由が必須。実行後は実プロセスhealth確認まで通す）
    python3 -m tools.manual_recovery execute \
        --install-dir /opt/ai-resident \
        --config /etc/ai-resident/edge-config.toml \
        --heartbeat-file /var/lib/ai-resident/edge-heartbeat.json \
        --choice restore_old --confirm restore_old \
        --actor <実施者> --reason <理由>

    # 新版再適用はジャーナルと版・署名が一致するパッケージと
    # 更新検証用公開鍵（env名指定）が必要
    python3 -m tools.manual_recovery execute ... \
        --choice reapply_new --confirm reapply_new \
        --package-dir <パッケージdir> \
        --verify-public-key-env AI_RESIDENT_UPDATE_VERIFY_PUBLIC_KEY

    # 3. スナップショット保持管理（既定保持30日。一覧は読み取り
    #    専用、整理は明示確認＋記録付き）
    python3 -m tools.manual_recovery snapshots \
        --install-dir /opt/ai-resident
    python3 -m tools.manual_recovery cleanup \
        --install-dir /opt/ai-resident \
        --confirm cleanup_expired --actor <実施者> --reason <理由>

選択・確認が無い実行は設置ファイルへ一切触れず非0終了する。
発生・回復完了・保持整理は通知接続入口（edge.manual_notify、
第319波）へ最小payload（状態区分・版・時刻・診断参照hashだけ）
で保留記録され、常駐子の起動・稼働時に既存Edge事象報告経由で
Coreの通知経路へ渡る。診断には保留件数（held）が出る。
health確認は常駐入口（tools.run_service）を子プロセスとして
実際に起動し heartbeat を待つ。確認後は子を止めるため、回復
成立後は通常どおり systemd unit を起動し直すこと。
"""
from __future__ import annotations

import argparse
import json
import os
import sys

import edge.manual_notify as manual_notify
from edge.manual_recovery import (CHOICES, ManualRecoveryError,
                                  cleanup_expired_snapshots, diagnose,
                                  execute_choice, snapshot_retention)
from edge.update_apply import load_package
from tools.update_restart import (DEFAULT_HEALTH_TIMEOUT_SECONDS,
                                  ServiceProcess, edge_service_argv)


def _emit(payload: dict) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2,
                     sort_keys=True))


def _add_common(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--install-dir", default=".")
    parser.add_argument("--update-journal-file", default="")
    parser.add_argument("--update-backup-dir", default="")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="manual_required 回復運用入口と"
                    "スナップショット保持管理")
    sub = parser.add_subparsers(dest="command", required=True)

    p_diag = sub.add_parser(
        "diagnose", help="状態診断（読み取り専用）")
    _add_common(p_diag)

    p_exec = sub.add_parser(
        "execute", help="明示選択回復（確認記録必須）")
    _add_common(p_exec)
    p_exec.add_argument("--choice", choices=CHOICES, required=True)
    p_exec.add_argument(
        "--confirm", default="",
        help="--choice と同じ文字列を明示する確認")
    p_exec.add_argument("--actor", default="")
    p_exec.add_argument("--reason", default="")
    p_exec.add_argument("--config", default="",
                        help="常駐入口設定（health実起動用）")
    p_exec.add_argument("--heartbeat-file", default="")
    p_exec.add_argument("--package-dir", default="",
                        help="reapply_new 用パッケージdir")
    p_exec.add_argument("--verify-public-key-env", default="",
                        help="更新検証用公開鍵を持つ環境変数名")
    p_exec.add_argument(
        "--health-timeout-seconds", type=float,
        default=DEFAULT_HEALTH_TIMEOUT_SECONDS)
    p_exec.add_argument("--stop-timeout-seconds", type=float,
                        default=10.0)
    p_exec.add_argument(
        "--offline-deps-dir", default="",
        help="lock変更版の新版再適用でvenv再構築に使う"
             "オフライン依存束の展開先（wheelhouseを含むdir）")

    p_snap = sub.add_parser(
        "snapshots", help="スナップショット保持一覧（読み取り専用）")
    _add_common(p_snap)
    p_snap.add_argument("--retention-days", type=float, default=None)

    p_clean = sub.add_parser(
        "cleanup", help="保持期間超過の旧世代整理（記録付き）")
    _add_common(p_clean)
    p_clean.add_argument("--confirm", default="",
                         help="cleanup_expired を明示する確認")
    p_clean.add_argument("--actor", default="")
    p_clean.add_argument("--reason", default="")
    p_clean.add_argument("--retention-days", type=float, default=None)

    args = parser.parse_args(argv)
    try:
        if args.command == "diagnose":
            result = diagnose(
                args.install_dir,
                journal_file=args.update_journal_file,
                backup_dir=args.update_backup_dir)
            _emit(result)
            return 0 if result["state"] != "manual_required" else 1
        if args.command == "snapshots":
            _emit(snapshot_retention(
                args.install_dir,
                journal_file=args.update_journal_file,
                backup_dir=args.update_backup_dir,
                retention_days_override=args.retention_days))
            return 0
        if args.command == "cleanup":
            result = cleanup_expired_snapshots(
                args.install_dir, confirm=args.confirm,
                actor=args.actor, reason=args.reason,
                journal_file=args.update_journal_file,
                backup_dir=args.update_backup_dir,
                retention_days_override=args.retention_days)
            _emit(result)
            return 0 if not result["failed"] else 1
        # execute
        if args.choice != "continue_manual" and not args.config:
            # health実起動できない状態でファイルを変更しない。
            raise ManualRecoveryError("config_required_for_health")
        manifest = files = None
        public_key = ""
        if args.choice == "reapply_new":
            if not args.package_dir:
                raise ManualRecoveryError("reapply_package_required")
            manifest, files = load_package(args.package_dir)
            if args.verify_public_key_env:
                public_key = str(os.environ.get(
                    args.verify_public_key_env, "") or "").strip()
        service = None

        def _health_check() -> bool:
            # 常駐入口を実起動してheartbeatまで確認し、確認後に
            # 止める（回復後の通常起動はsystemd unitが行う）。
            if not args.config:
                raise ManualRecoveryError("config_required_for_health")
            nonlocal service
            # health実起動の子が通知保留を送出できるよう置き場を
            # 明示する（第319波）。
            os.environ[manual_notify.ENV_NOTIFICATION_FILE] = str(
                manual_notify.notification_path(
                    args.install_dir, args.update_journal_file))
            service = ServiceProcess(
                edge_service_argv(args.config, args.heartbeat_file,
                                  args.install_dir),
                cwd=args.install_dir,
                log=lambda _payload: None,
                # 子のログでstdoutの結果JSONを汚さない。
                stdout=sys.stderr)
            service.start()
            try:
                return service.wait_healthy(
                    args.heartbeat_file,
                    timeout_seconds=args.health_timeout_seconds)
            finally:
                service.stop(
                    timeout_seconds=args.stop_timeout_seconds)

        result = execute_choice(
            args.install_dir, choice=args.choice,
            confirm=args.confirm, actor=args.actor,
            reason=args.reason, health_check=_health_check,
            manifest=manifest, files=files,
            verify_public_key=public_key,
            journal_file=args.update_journal_file,
            backup_dir=args.update_backup_dir,
            offline_deps_dir=args.offline_deps_dir)
        _emit(result)
        return 0 if result["journal_phase"] != "manual_required" \
            and result["action"] != "continue_manual" else 1
    except ManualRecoveryError as exc:
        _emit({"ok": False, "error": "manual_recovery_refused",
               "reason": exc.reason})
        return 1
    except (OSError, ValueError) as exc:
        _emit({"ok": False, "error": type(exc).__name__,
               "detail": str(exc)})
        return 1


if __name__ == "__main__":
    sys.exit(main())
