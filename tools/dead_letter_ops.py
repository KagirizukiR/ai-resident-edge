"""dead letter滞留の整理CLI（運用者明示操作専用、配布対象）。

常駐Edgeと同じ設定（--config）を読み、同じedge.dbの滞留を
一覧・再送・破棄・監査表示する。本文・宛先は表示しない。

    python3 -m tools.dead_letter_ops --config <edge-config.toml> list
    python3 -m tools.dead_letter_ops --config <edge-config.toml> \
        resend --kind ack --all --operator <運用者名> \
        --reason core_recovered
    python3 -m tools.dead_letter_ops --config <edge-config.toml> \
        discard --kind egress --key <冪等キー> \
        --operator <運用者名> --reason stale_expired
    python3 -m tools.dead_letter_ops --config <edge-config.toml> audit
    python3 -m tools.dead_letter_ops --config <edge-config.toml> verify

契約（integration.dead_letter）:
- 再送・破棄は運用者名と理由コード（列挙）が必須。理由なし・
  列挙外は拒否され、状態は変わらない。
- 本CLI自身は投稿・送信を行わない。再送は滞留をpendingへ
  戻すだけで、実送信は常駐EdgeのPendingWorker（egress再送・
  ack flush）が既存経路で行う。常駐停止中に再送へ回した分は
  次回起動後に送られる。
- 整理で滞留が0になれば、常駐側の次回観測で
  dead_letter_backlogのresolved報告が預けられる。停止中に
  整理した場合も、次回起動後の最初の観測で照合報告される。
- 全操作は監査テーブルへ記録される（誰が・いつ・何件・理由）。
  監査行はhash連鎖化されており（第275波）、verify は連鎖・
  旧行アンカーを検証して改竄・欠落・順序入替を検知する
  （検知時はexit 1）。整理操作・verifyのたびに監査要約
  （件数・直近hash・verify結果のみ）がack outboxへ預けられ、
  常駐EdgeのflushでCore台帳へ届く。本CLI自身は送信しない。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from typing import Mapping

from edge.egress import Egress
from integration.dead_letter import (DEAD_LETTER_KINDS,
                                     DISCARD_REASON_CODES,
                                     RESEND_REASON_CODES,
                                     DeadLetterOps, DeadLetterStore)
from integration.worker import AckOutbox
from shared.config import ConfigError, load_config, load_env_file, require
from shared.signing import normalize_public_keys


def _public_keys(config: dict, environ: Mapping[str, str]) -> list[bytes]:
    # tools.run_service と同じ解決規則（検証用公開鍵のみ）。
    edge_config = config.get("edge") or {}
    for forbidden in ("signing_private_key", "signing_key"):
        if forbidden in edge_config:
            raise ValueError(
                "edge config must not contain a signing secret key; "
                "Edge holds the verify public key only")
    ref = str(require(config, "edge.verify_public_key"))
    if ref.startswith("env:"):
        value = environ.get(ref[4:].strip(), "")
        if not value:
            raise ConfigError(
                f"environment variable is not set: {ref[4:].strip()}")
    else:
        value = ref
    return normalize_public_keys(
        [part.strip() for part in value.split(",") if part.strip()])


def build_ops(config: dict,
              environ: Mapping[str, str] | None = None) -> DeadLetterOps:
    """設定から整理経路を組み立てる。送信経路は持たない。"""
    env = os.environ if environ is None else environ
    db_path = str(require(config, "edge.db_path"))
    # sender未注入のEgressはモック送信だが、本CLIはdeliverを
    # 呼ばないため投稿は発生しない。再送はpendingへ戻すだけ。
    egress = Egress(_public_keys(config, env), db_path=db_path)
    return DeadLetterOps(egress, AckOutbox(db_path),
                         DeadLetterStore(db_path))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="dead letter滞留の整理（一覧・再送・破棄・監査）")
    parser.add_argument("--config", required=True)
    parser.add_argument("--env-file", default="",
                        help="systemd EnvironmentFile形式のenvファイル")
    sub = parser.add_subparsers(dest="command", required=True)
    list_parser = sub.add_parser("list", help="滞留一覧（メタデータのみ）")
    list_parser.add_argument("--kind", choices=DEAD_LETTER_KINDS,
                             default=None)
    for name, reasons in (("resend", RESEND_REASON_CODES),
                          ("discard", DISCARD_REASON_CODES)):
        action = sub.add_parser(name, help=f"滞留を{name}する")
        action.add_argument("--kind", choices=DEAD_LETTER_KINDS,
                            required=True)
        target = action.add_mutually_exclusive_group(required=True)
        target.add_argument("--key", help="対象キー（冪等キー等）")
        target.add_argument("--all", action="store_true",
                            help="その種別の全件")
        action.add_argument("--operator", required=True,
                            help="運用者名（監査記録用）")
        action.add_argument("--reason", required=True, choices=reasons,
                            help="理由コード（列挙、自由文不可）")
    audit_parser = sub.add_parser("audit", help="整理監査の表示")
    audit_parser.add_argument("--limit", type=int, default=100)
    sub.add_parser(
        "verify", help="監査hash連鎖の検証（改竄検知時はexit 1）")
    args = parser.parse_args(argv)
    try:
        if args.env_file:
            load_env_file(args.env_file)
        ops = build_ops(load_config(args.config))
        now = time.time()
        if args.command == "list":
            result: dict = {"ok": True, "dead_letter": ops.list(
                now, kind=args.kind)}
        elif args.command == "audit":
            result = {"ok": True, "audit": ops.audit_log(args.limit),
                      "verify": ops.verify_audit(now, report=False)}
        elif args.command == "verify":
            verified = ops.verify_audit(now)
            result = {"ok": verified["ok"], "verify": verified}
        else:
            key = None if args.all else args.key
            apply = ops.resend if args.command == "resend" \
                else ops.discard
            result = apply(args.kind, key, operator=args.operator,
                           reason_code=args.reason, now=now)
    except (ConfigError, ValueError, OSError) as exc:
        print(json.dumps({"ok": False, "error": type(exc).__name__,
                          "detail": str(exc)}, ensure_ascii=False))
        return 1
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    sys.exit(main())
