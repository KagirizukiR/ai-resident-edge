#!/usr/bin/env python3
"""検証用runnerの薄い入口。配線の正本は integration.verification_runner。

使い方（トークンは環境変数で渡す。値を引数・ファイルへ書かない）:
  AI_RESIDENT_DISCORD_TOKEN=... AI_RESIDENT_TENANT_TOKEN=... \\
  AI_RESIDENT_VERIFY_PUBLIC_KEY=... \\
  python3 tools/run_verification.py run --config edge.toml
  python3 tools/run_verification.py run --config edge.toml \\
      --duration-seconds 600
  python3 tools/run_verification.py status --config edge.toml
  python3 tools/run_verification.py preflight --config edge.toml
  python3 tools/run_verification.py preflight --config edge.toml --online
  python3 tools/run_verification.py live-round --config edge.toml \\
      --confirm-live-probe
      # トークン格納直後の実接続1周: preflight→同意ロール確認→
      # text固定プローブ送受信→VC接続確認を1接続で通して切断する
  python3 tools/run_verification.py shadow-round --config edge.toml \
      --confirm-shadow
      # 影武者開始（トークン格納後1コマンド）: Gateway受信のみ・
      # 生成はmock既定・投稿/DM/ロール/VCなし・既定7日で自動停止。
      # 設定は edge.egress.mode = "shadow" が必須。
  python3 tools/run_verification.py shadow-round --config edge.toml \
      --synthetic-events events.jsonl
      # 無接続の合成1周（候補抽出→判定→生成→sink→台帳の実測用）
  python3 tools/run_verification.py shadow-report --config edge.toml \
      --day 0   # 運用日の日次集計を台帳へ記録
  python3 tools/run_verification.py shadow-gate --config edge.toml
      # 7日判定（満了・日次報告・安全違反・暴走・検知遅れ）
  python3 tools/run_verification.py consent grant --config edge.toml \\
      --user-id <DiscordユーザーID>
  python3 tools/run_verification.py consent revoke --config edge.toml \\
      --user-id <DiscordユーザーID>
  python3 tools/run_verification.py consent status --config edge.toml \\
      --user-id <DiscordユーザーID>

kill switchは state_dir/KILL_SWITCH ファイルの作成/削除で操作する
（runnerが1秒間隔で反映する。状態はstatusとmetrics.jsonlで可視）。

終了コード: 0=正常、2=設定/トークン不足、3=セッション確認失敗。
"""
from __future__ import annotations

import argparse
import asyncio
import json
import signal
import sys
import time
from pathlib import Path

if __package__ in (None, ""):  # direct script execution
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from edge.consent import ConsentStore
from edge.memory import MEMORY_KIND_VOICE_TRANSCRIPT, MemoryStore
from edge.retention import RetentionSweeper
from edge.voice import VOICE_CONSENT_SCOPE
from integration.live_preflight import (live_round, offline_preflight,
                                        online_preflight)
from integration.shadow_round import (shadow_daily_report, shadow_gate,
                                      shadow_offline_preflight,
                                      shadow_round)
from integration.verification_runner import (TRANSCRIPTS_FILENAME,
                                             TranscriptSink,
                                             VerificationConfig,
                                             VerificationRunner)
from shared.config import ConfigError, load_config


def _load_runner(config_path: str) -> VerificationRunner:
    config = VerificationConfig.from_config_dict(load_config(config_path))
    return VerificationRunner(config)


def _transcripts(config: VerificationConfig) -> TranscriptSink:
    return TranscriptSink(
        Path(config.state_dir).expanduser() / TRANSCRIPTS_FILENAME)


def _consent_command(args) -> int:
    config = VerificationConfig.from_config_dict(
        load_config(args.config))
    store = ConsentStore(config.db_path)
    try:
        transcripts_deleted = 0
        memory_voice_deleted = 0
        if args.action == "grant":
            store.grant(args.user_id, VOICE_CONSENT_SCOPE, time.time())
        elif args.action == "revoke":
            store.revoke(args.user_id, VOICE_CONSENT_SCOPE, time.time())
            # 過去文字起こし記録も対象者分だけ消す（runner撤回と同型）。
            # 記憶内はkind=voice_transcript分だけ（text・旧行は不変）。
            transcripts_deleted = _transcripts(config).delete_user(
                args.user_id)
            memory = MemoryStore(config.db_path)
            try:
                memory_voice_deleted = memory.delete_user_kind(
                    args.user_id, MEMORY_KIND_VOICE_TRANSCRIPT)
            finally:
                memory.close()
        print(json.dumps({
            "user_id": args.user_id, "scope": VOICE_CONSENT_SCOPE,
            "consented": store.is_consented(args.user_id,
                                            VOICE_CONSENT_SCOPE),
            "transcripts_deleted": transcripts_deleted,
            "memory_voice_deleted": memory_voice_deleted},
            ensure_ascii=False))
        return 0
    finally:
        store.close()


def _deletion_command(args) -> int:
    """メンバー削除請求: 既存RetentionSweeper経路で即時実行する。"""
    config = VerificationConfig.from_config_dict(
        load_config(args.config))
    memory = MemoryStore(config.db_path)
    consent = ConsentStore(config.db_path)
    sweeper = RetentionSweeper(
        memory, consent, db_path=config.db_path,
        transcripts=_transcripts(config))
    try:
        now = time.time()
        sweeper.request_deletion(args.user_id, now)
        completed = sweeper.process_deletion_requests(now)
        mine = [r for r in completed if r.user_id == args.user_id]
        print(json.dumps({
            "user_id": args.user_id,
            "status": mine[-1].status if mine else "pending",
            "deleted_count": mine[-1].deleted_count if mine else 0,
            "due_at": mine[-1].due_at if mine else None},
            ensure_ascii=False))
        return 0 if mine else 2
    finally:
        sweeper.close()
        consent.close()
        memory.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="AI住人システム検証用runner（実証6点の配線）")
    sub = parser.add_subparsers(dest="command", required=True)
    run_parser = sub.add_parser("run", help="セッション確認から常駐する")
    run_parser.add_argument("--config", required=True)
    run_parser.add_argument("--duration-seconds", type=float, default=None,
                            help="指定秒数で自動停止する（実証用）")
    status_parser = sub.add_parser(
        "status", help="設定不足と証拠ファイル件数だけを表示する")
    status_parser.add_argument("--config", required=True)
    preflight_parser = sub.add_parser(
        "preflight",
        help="実接続1周の開始前判定（既定は無接続、--onlineで"
             "セッション確認→Gateway 1回接続→権限preflight→切断。"
             "送信・VC参加はしない）")
    preflight_parser.add_argument("--config", required=True)
    preflight_parser.add_argument(
        "--online", action="store_true",
        help="トークン格納後に実接続して同意ロール・権限を実測する")
    preflight_parser.add_argument("--timeout-seconds", type=float,
                                  default=30.0)
    round_parser = sub.add_parser(
        "live-round",
        help="実接続1周を1コマンドで通す（preflight→同意ロール確認→"
             "text固定プローブ送受信→VC接続確認→切断）。"
             "--confirm-live-probe必須")
    round_parser.add_argument("--config", required=True)
    round_parser.add_argument(
        "--confirm-live-probe", action="store_true",
        help="固定プローブ1件の送信とVC接続を明示確認する")
    round_parser.add_argument(
        "--skip-send", action="store_true",
        help="送信せず運用者の投稿受信を待つ")
    round_parser.add_argument(
        "--skip-voice", action="store_true", help="VC接続確認を省く")
    round_parser.add_argument(
        "--text-channel-id", default="",
        help="プローブ宛先（設定済みtextチャンネルのみ。既定は先頭）")
    round_parser.add_argument("--timeout-seconds", type=float,
                              default=30.0)
    round_parser.add_argument("--receive-timeout-seconds", type=float,
                              default=30.0)
    shadow_parser = sub.add_parser(
        "shadow-round",
        help="影武者1周/開始（投稿せず生成だけ記録。実開始は"
             "--confirm-shadow必須・既定7日で自動停止、"
             "--synthetic-eventsで無接続合成1周）")
    shadow_parser.add_argument("--config", required=True)
    shadow_parser.add_argument(
        "--confirm-shadow", action="store_true",
        help="実Gateway受信の影武者開始を明示確認する")
    shadow_parser.add_argument(
        "--duration-seconds", type=float, default=None,
        help="影武者の稼働秒数（既定7日）")
    shadow_parser.add_argument(
        "--synthetic-events", default="",
        help="合成イベントJSONL（1行1イベント）。指定時は無接続")
    shadow_parser.add_argument(
        "--preflight-only", action="store_true",
        help="無接続preflightだけを表示する")
    report_parser = sub.add_parser(
        "shadow-report", help="影武者の運用日集計を台帳へ記録する")
    report_parser.add_argument("--config", required=True)
    report_parser.add_argument("--day", type=int, required=True)
    gate_parser = sub.add_parser(
        "shadow-gate", help="影武者7日判定を機械評価する")
    gate_parser.add_argument("--config", required=True)
    consent_parser = sub.add_parser(
        "consent", help="VC同意の付与/撤回/照会（同意記録の正本へ書く）")
    consent_parser.add_argument("action",
                                choices=["grant", "revoke", "status"])
    consent_parser.add_argument("--config", required=True)
    consent_parser.add_argument("--user-id", required=True)
    deletion_parser = sub.add_parser(
        "deletion",
        help="メンバー削除請求を即時実行する（記憶＋過去文字起こし"
             "削除＋同意撤回、消し残し確認付き）")
    deletion_parser.add_argument("--config", required=True)
    deletion_parser.add_argument("--user-id", required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == "consent":
            return _consent_command(args)
        if args.command == "deletion":
            return _deletion_command(args)
        if args.command == "preflight":
            config = load_config(args.config)
            if not args.online:
                result = offline_preflight(config)
                print(json.dumps(result, ensure_ascii=False))
                return 0 if result["ready_for_live"] else 2
            result = asyncio.run(online_preflight(
                config, timeout_seconds=args.timeout_seconds))
            print(json.dumps(result, ensure_ascii=False))
            return int(result["exit_code"])
        if args.command == "live-round":
            result = asyncio.run(live_round(
                load_config(args.config),
                confirm_live_probe=args.confirm_live_probe,
                send_probe=not args.skip_send,
                join_voice=not args.skip_voice,
                text_channel_id=args.text_channel_id,
                timeout_seconds=args.timeout_seconds,
                receive_timeout_seconds=args.receive_timeout_seconds))
            print(json.dumps(result, ensure_ascii=False))
            return int(result["exit_code"])
        if args.command == "shadow-round":
            config = load_config(args.config)
            if args.preflight_only:
                result = shadow_offline_preflight(config)
                print(json.dumps(result, ensure_ascii=False))
                return 0 if result["ready_for_shadow"] else 2
            synthetic = None
            if args.synthetic_events:
                synthetic = [
                    json.loads(line) for line in
                    Path(args.synthetic_events).read_text(
                        encoding="utf-8").splitlines() if line.strip()]
            kwargs = {}
            if args.duration_seconds is not None:
                if args.duration_seconds <= 0:
                    parser.error("--duration-seconds must be positive")
                kwargs["duration_seconds"] = args.duration_seconds

            async def _shadow() -> int:
                task = asyncio.ensure_future(shadow_round(
                    config, confirm_shadow=args.confirm_shadow,
                    synthetic_events=synthetic, **kwargs))
                loop = asyncio.get_running_loop()
                for sig in (signal.SIGTERM, signal.SIGINT):
                    try:
                        loop.add_signal_handler(sig, task.cancel)
                    except NotImplementedError:  # pragma: no cover
                        pass
                try:
                    result = await task
                except asyncio.CancelledError:
                    return 0
                print(json.dumps(result, ensure_ascii=False))
                return int(result["exit_code"])

            return asyncio.run(_shadow())
        if args.command == "shadow-report":
            result = shadow_daily_report(
                load_config(args.config), day=args.day)
            print(json.dumps(result, ensure_ascii=False))
            return int(result["exit_code"])
        if args.command == "shadow-gate":
            result = shadow_gate(load_config(args.config))
            print(json.dumps(result, ensure_ascii=False))
            return int(result["exit_code"])
        runner = _load_runner(args.config)
        if args.command == "status":
            print(json.dumps(runner.status(), ensure_ascii=False))
            return 0 if not runner.config.missing_fields() else 2
        if args.duration_seconds is not None \
                and args.duration_seconds <= 0:
            parser.error("--duration-seconds must be positive")

        async def _run() -> int:
            task = asyncio.ensure_future(
                runner.run(duration_seconds=args.duration_seconds))
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGTERM, signal.SIGINT):
                try:
                    loop.add_signal_handler(sig, task.cancel)
                except NotImplementedError:  # pragma: no cover
                    pass
            try:
                return await task
            except asyncio.CancelledError:
                return 0

        return asyncio.run(_run())
    except (ConfigError, ValueError, OSError) as exc:
        print(json.dumps({"ok": False, "error": type(exc).__name__,
                          "detail": str(exc)}, ensure_ascii=False))
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
