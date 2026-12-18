"""解約時のデータ引き渡し生成（顧客VM側・Edge配布対象、第292波）。

Edge停止後に、Edge DBのデータ引き渡し束を生成する:

    python3 -m tools.data_handover --edge-db <edge.db> \
        --out <handover-dir> --tenant <tenant> \
        --contract-ended-at <epoch秒>

束の中身は Edge DB の一貫複製（data.db、権限600）と manifest.json
（権限600）だけである。env・トークン・秘密鍵などの秘密値は束へ
入れない（DB複製だけを対象とし、設定ファイルは複写しない）。
manifest は tenant・契約終了時刻・生成時刻・表ごとの行数・
ファイルの sha256・保持期間削除の予定（同意記録は終了後90日、
会話・記憶は記録から180日、バックアップは30日ローテーション）を
持ち、Core側の削除通知（tools.contract_termination notify-deletion）
が tenant と終了時刻の一致を照合する根拠になる。引き渡し済み束
自体は保持期間削除の対象に含めない（受領後の保管は顧客側）。
ネットワーク送信能力は持たない。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys
import time
from pathlib import Path

from shared.storage import backup_db

DAY = 86400.0
FORMAT = "ai-resident-data-handover/1"
_EXCLUDED_TABLES = {"sqlite_sequence", "schema_migrations"}


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _table_counts(db_path: Path) -> dict[str, int]:
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        result = conn.execute("PRAGMA integrity_check").fetchone()
        if not result or result[0] != "ok":
            raise ValueError(
                f"handover db integrity check failed: {result}")
        names = [row[0] for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
            " ORDER BY name")]
        counts = {}
        for name in names:
            if name in _EXCLUDED_TABLES:
                continue
            counts[name] = int(conn.execute(
                f'SELECT COUNT(*) FROM "{name}"').fetchone()[0])
        return counts
    finally:
        conn.close()


def build_data_handover(edge_db_path: str, out_dir: str, *,
                        tenant_id: str,
                        contract_ended_at: float,
                        now: float | None = None) -> dict:
    """引き渡し束を新規生成し manifest を返す。既存束は上書きしない。"""
    if not tenant_id:
        raise ValueError("tenant_id is required")
    source = Path(edge_db_path).expanduser()
    if not source.exists():
        raise ValueError(f"edge db does not exist: {edge_db_path}")
    target = Path(out_dir).expanduser()
    if target.exists() and any(target.iterdir()):
        raise ValueError(f"handover out dir is not empty: {out_dir}")
    target.mkdir(parents=True, exist_ok=True)
    os.chmod(target, 0o700)
    at = time.time() if now is None else float(now)
    ended = float(contract_ended_at)
    data_path = target / "data.db"
    backup_db(str(source), str(data_path))
    os.chmod(data_path, 0o600)
    tables = _table_counts(data_path)
    manifest = {
        "format": FORMAT,
        "tenant_id": tenant_id,
        "generated_at": at,
        "contract_ended_at": ended,
        "files": [{"name": "data.db",
                   "bytes": data_path.stat().st_size,
                   "sha256": _sha256(data_path)}],
        "tables": tables,
        "total_rows": sum(tables.values()),
        "deletion_schedule": {
            "consent_and_core_audit_due_at": ended + 90 * DAY,
            "memory_retention_days": 180,
            "backup_rotation_days": 30,
        },
        "secrets_included": False,
        "handed_over_copy_excluded_from_retention_deletion": True,
    }
    manifest_path = target / "manifest.json"
    fd = os.open(manifest_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                 0o600)
    try:
        os.fchmod(fd, 0o600)
        os.write(fd, (json.dumps(manifest, ensure_ascii=False,
                                 indent=2) + "\n").encode("utf-8"))
        os.fsync(fd)
    finally:
        os.close(fd)
    return {**manifest, "out_dir": str(target),
            "manifest_path": str(manifest_path)}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="解約時のデータ引き渡し束を生成する（Edge側）")
    parser.add_argument("--edge-db", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--tenant", required=True)
    parser.add_argument("--contract-ended-at", required=True, type=float)
    args = parser.parse_args(argv)
    try:
        result = build_data_handover(
            args.edge_db, args.out, tenant_id=args.tenant,
            contract_ended_at=args.contract_ended_at)
    except (ValueError, FileExistsError) as exc:
        print(json.dumps({"ok": False, "error": type(exc).__name__,
                          "message": str(exc)}, ensure_ascii=False),
              file=sys.stderr)
        return 1
    print(json.dumps({"ok": True, **result},
                     ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
