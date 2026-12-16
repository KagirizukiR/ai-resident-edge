"""Customer Edge常駐入口の雛形（配布対象）。

systemd unitから呼ばれる想定の最小常駐プロセス。やることは
設定とDBの健全性確認、秘密参照（env:NAME）が解決できることの
確認、検証用公開鍵の形式確認、heartbeatファイルの定期更新、
安全停止だけである。

Edgeが持つ秘密は顧客トークンだけであり、署名秘密鍵は持たない。
Core側の入口は tools.run_core_service に分離してあり、Edge配布物
には入らない。Discord実接続は未実装であり、この入口は接続を行わない。

秘密の実値は表示・記録しない。確認結果には変数名と公開鍵指紋だけを出す。
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import sqlite3
import time
from pathlib import Path

from shared.config import ConfigError, load_config, require, resolve_secret_ref
from shared.signing import key_fingerprint, normalize_public_keys


def check_database(db_path: str) -> dict:
    """DBの存在・整合性・テーブル数を確認する（Edge/Core共通部品）。"""
    result = {
        "db_path": db_path,
        "db_exists": Path(db_path).expanduser().exists(),
        "integrity": "missing",
        "tables": 0,
    }
    if result["db_exists"]:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            row = conn.execute("PRAGMA integrity_check").fetchone()
            result["integrity"] = str(row[0]) if row else "unknown"
            result["tables"] = int(conn.execute(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table'"
            ).fetchone()[0])
        finally:
            conn.close()
    result["ok"] = result["db_exists"] and result["integrity"] == "ok"
    return result


def verify_public_key_fingerprints(config: dict) -> list[str]:
    """Edge設定の検証用公開鍵を検証し、指紋だけを返す。

    公開鍵は env:NAME 参照または64hex直書き、カンマ区切りで複数可
    （ローテーション重複期間）。Edge設定に署名秘密鍵の項目が
    混ざっていたら、配布境界違反として拒否する。
    """
    edge_config = config.get("edge") or {}
    for forbidden in ("signing_private_key", "signing_key"):
        if forbidden in edge_config:
            raise ValueError(
                "edge config must not contain a signing secret key; "
                "Edge holds the verify public key only")
    ref = str(require(config, "edge.verify_public_key"))
    value = resolve_secret_ref(ref) if ref.startswith("env:") else ref
    keys = normalize_public_keys(
        [part.strip() for part in value.split(",") if part.strip()])
    return [key_fingerprint(key) for key in keys]


def check_service(role: str, config: dict) -> dict:
    """Edge起動前チェック。秘密の実値は結果へ含めない。"""
    if role != "edge":
        raise ValueError(
            f"unknown role for Edge entry point: {role} "
            "(Core uses tools.run_core_service)")
    tenant_id = str(require(config, "tenant_id"))
    db_path = str(require(config, "edge.db_path"))
    secret_ref = str(require(config, "edge.tenant_token"))
    resolve_secret_ref(secret_ref)  # 実値は捨てる。解決可否だけ確認する。
    result = {
        "role": "edge",
        "tenant_id": tenant_id,
        "secret_env": secret_ref[4:],
        "signing_public_key_fingerprints":
            verify_public_key_fingerprints(config),
        **check_database(db_path),
    }
    return result


def write_heartbeat(path: str, payload: dict) -> None:
    target = Path(path).expanduser()
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(target.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False) + "\n",
                   encoding="utf-8")
    os.replace(tmp, target)


def run_loop(role: str, status: dict, heartbeat_file: str,
             interval_seconds: float, once: bool) -> int:
    """heartbeatを定期更新し、SIGTERM/SIGINTで安全停止する共通部品。"""
    heartbeat = heartbeat_file or f"data/{role}-heartbeat.json"
    stopped = False

    def _stop(signum, frame):  # noqa: ARG001
        nonlocal stopped
        stopped = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    while not stopped:
        write_heartbeat(heartbeat, {
            "role": role, "tenant_id": status["tenant_id"],
            "pid": os.getpid(), "at": time.time(), "ok": True})
        if once:
            break
        deadline = time.time() + interval_seconds
        while not stopped and time.time() < deadline:
            time.sleep(min(0.2, max(0.0, deadline - time.time())))
    print(json.dumps({"ok": True, "role": role,
                      "stopped": True}, ensure_ascii=False))
    return 0


def service_main(role: str, check_fn, argv: list[str] | None = None) -> int:
    """Edge/Core共通のCLI骨格。check_fnだけが役割ごとに異なる。"""
    parser = argparse.ArgumentParser(
        description="AI住人システム常駐入口（雛形・実接続なし）")
    parser.add_argument("--role", choices=[role], default=role)
    parser.add_argument("--config", required=True)
    parser.add_argument("--heartbeat-file", default="")
    parser.add_argument("--interval-seconds", type=float, default=10.0)
    parser.add_argument("--check", action="store_true",
                        help="起動前チェックだけ行って終了する")
    parser.add_argument("--once", action="store_true",
                        help="heartbeatを1回書いて終了する（訓練用）")
    args = parser.parse_args(argv)
    if args.interval_seconds <= 0:
        parser.error("--interval-seconds must be positive")
    try:
        config = load_config(args.config)
        status = check_fn(config)
    except (ConfigError, ValueError, OSError, sqlite3.Error) as exc:
        print(json.dumps({"ok": False, "error": type(exc).__name__,
                          "detail": str(exc)}, ensure_ascii=False))
        return 1
    if args.check:
        print(json.dumps(status, ensure_ascii=False))
        return 0 if status["ok"] else 1
    if not status["ok"]:
        print(json.dumps(status, ensure_ascii=False))
        return 1
    return run_loop(role, status, args.heartbeat_file,
                    args.interval_seconds, args.once)


def main(argv: list[str] | None = None) -> int:
    return service_main(
        "edge", lambda config: check_service("edge", config), argv)


if __name__ == "__main__":
    raise SystemExit(main())
