"""edge.manual_notify: manual_required通知接続入口（第319波）。

監督入口（tools.update_restart）が manual_required で終了し
続ける間、常駐子プロセスは起動しておらず、Edge→Coreの通常
報告経路（ack outbox）は使えない。webhook宛先・署名秘密を
顧客VMへ置く設計は採らない（秘密はCore側だけが持ち、配送は
既存の通知webhook配送・第二連絡先routingが所有する）。

本モジュールはその手前の「保留記録」だけを持つ:

1. 発生・回復完了・保持整理の事象を、最小payload（状態区分・
   版・時刻・診断参照hashだけ。本文・秘密値・実施者・理由
   自由文なし）で設置先直下の保留ファイルへ追記する。
   ネットワーク能力は持たない。
2. 同一状態（事象＋版の組。診断参照hashは記録ごとに
   変わりうるため同一性には使わない）の再記録は再通知間隔
   （既定3600秒、envで変更可）の間は抑制する。監督の再起動
   ループで保留が膨らまない。間隔を過ぎた再記録は再通知
   として残る。
3. 常駐子が次に起動・稼働した時点で、保留分を既存のEdge事象
   報告（ack outbox、status=edge_escalation）へ順序どおり
   預ける（flush_pending）。預け入れは決定的record_idで
   冪等であり、途中で落ちても再flushで二重にならない。
   Core側では発生がcritical追跡（未確認段階で第一→第二
   連絡先へescalation）、回復完了が解消＋注意通知、保持
   整理が注意通知になる。宛先未設定時はCore側outboxで
   heldとして可視化される（既存契約）。
4. 保留件数は status() で可視化する。子が起動できない間も
   診断（tools.manual_recovery diagnose）に保留件数が出る。

限界の明示: manual_required継続中は保留がEdge内に留まり、
Coreへの到達は回復後の子起動時になる。継続中の即時検知は
Core側heartbeat途絶（heartbeat_critical）が担い、本入口は
原因区分（manual_required）と回復・整理の帰属を運ぶ。
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import time
import uuid
from collections.abc import Callable, Mapping
from pathlib import Path

from .update_journal import (NOTIFICATION_FILENAME, journal_paths)

ENV_NOTIFICATION_FILE = "AI_RESIDENT_UPDATE_NOTIFICATION_FILE"
ENV_RENOTIFY_INTERVAL = "AI_RESIDENT_MANUAL_NOTIFY_INTERVAL_SECONDS"
DEFAULT_RENOTIFY_INTERVAL_SECONDS = 3600.0

# 事象 -> (Core側kind, state, reason_code)。shared.wire の列挙と
# 一致させる（列挙強制はCore記録時点でも行う）。
EVENTS = {
    "manual_required": ("update_manual_required", "active",
                        "manual_required"),
    "manual_recovered": ("update_manual_required", "resolved",
                         "recovered"),
    "snapshot_cleanup": ("update_snapshot_cleanup", "info",
                         "snapshot_cleanup"),
}

_VERSION = re.compile(r"^[0-9A-Za-z][0-9A-Za-z.+\-]{0,31}$")
_HASH = re.compile(r"^[0-9a-f]{64}$")


class ManualNotifyError(ValueError):
    """保留記録の拒否。reasonは機械判定用。"""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def notification_path(install_dir: str = ".", journal_file: str = "",
                      environ: Mapping[str, str] | None = None,
                      ) -> Path:
    """保留ファイルの置き場。優先順位は env > ジャーナルと同じdir。"""
    env = os.environ if environ is None else environ
    explicit = str(env.get(ENV_NOTIFICATION_FILE, "") or "").strip()
    if explicit:
        return Path(explicit).expanduser()
    journal_path, _backup = journal_paths(
        install_dir, journal_file, "", environ)
    return journal_path.parent / NOTIFICATION_FILENAME


def renotify_interval(environ: Mapping[str, str] | None = None,
                      override: float | None = None) -> float:
    if override is not None:
        interval = float(override)
    else:
        env = os.environ if environ is None else environ
        raw = str(env.get(ENV_RENOTIFY_INTERVAL, "") or "").strip()
        interval = float(raw) if raw \
            else DEFAULT_RENOTIFY_INTERVAL_SECONDS
    if interval < 0:
        raise ManualNotifyError("renotify_interval_negative")
    return interval


def diagnosis_hash(material: Mapping) -> str:
    """診断参照hash。材料は状態区分・版・件数・hash類だけに限る。"""
    return hashlib.sha256(json.dumps(
        dict(material), ensure_ascii=False,
        sort_keys=True).encode("utf-8")).hexdigest()


def _clean_version(value: str) -> str:
    text = str(value or "").strip()
    return text if _VERSION.match(text) else ""


def _clean_hash(value: str) -> str:
    text = str(value or "").strip().lower()
    return text if _HASH.match(text) else ""


def pending_events(path: str | Path) -> tuple[list[dict], int]:
    """保留事象を順序どおり読む。形式不正行は数えて飛ばす。"""
    target = Path(path).expanduser()
    events: list[dict] = []
    malformed = 0
    try:
        lines = target.read_text(encoding="utf-8").splitlines()
    except OSError:
        return events, malformed
    for line in lines:
        if not line.strip():
            continue
        try:
            record = json.loads(line)
        except ValueError:
            malformed += 1
            continue
        if not isinstance(record, dict) \
                or record.get("event") not in EVENTS \
                or not isinstance(record.get("event_at"),
                                  (int, float)):
            malformed += 1
            continue
        events.append(record)
    return events, malformed


def status(path: str | Path) -> dict:
    """保留の可視化（件数・最古時刻・事象別件数だけ）。"""
    events, malformed = pending_events(path)
    by_event: dict[str, int] = {}
    for record in events:
        by_event[record["event"]] = by_event.get(record["event"], 0) + 1
    return {"pending": len(events), "held": len(events),
            "malformed": malformed, "by_event": by_event,
            "oldest_at": (min(float(e["event_at"]) for e in events)
                          if events else None),
            "path": str(Path(path).expanduser())}


def record_event(install_dir: str, event: str, *,
                 from_version: str = "", to_version: str = "",
                 diagnosis_ref: str = "",
                 now: float | None = None,
                 journal_file: str = "",
                 environ: Mapping[str, str] | None = None,
                 interval_override: float | None = None) -> dict:
    """事象を保留へ記録する。同一状態の間隔内再記録は抑制する。

    記録するのは状態区分・版・時刻・診断参照hashだけである。
    戻り値: recorded / suppressed と保留件数。書けない場合は
    例外で伝える（呼び出し側が可視化し、回復自体は止めない）。
    """
    if event not in EVENTS:
        raise ManualNotifyError(f"unknown_event:{event}")
    moment = time.time() if now is None else float(now)
    kind, state, reason_code = EVENTS[event]
    ref = _clean_hash(diagnosis_ref) or diagnosis_hash({
        "event": event, "from_version": _clean_version(from_version),
        "to_version": _clean_version(to_version)})
    path = notification_path(install_dir, journal_file, environ)
    interval = renotify_interval(environ, interval_override)
    events, _malformed = pending_events(path)
    for record in reversed(events):
        if record.get("event") == event \
                and record.get("from_version", "") == \
                _clean_version(from_version) \
                and record.get("to_version", "") == \
                _clean_version(to_version):
            if moment - float(record["event_at"]) < interval:
                return {"recorded": False, "suppressed": True,
                        "event": event, "pending": len(events),
                        "held": len(events), "path": str(path),
                        "renotify_interval_seconds": interval}
            break
    record = {
        "record_id": uuid.uuid4().hex,
        "event": event, "kind": kind, "state": state,
        "reason_code": reason_code,
        "from_version": _clean_version(from_version),
        "to_version": _clean_version(to_version),
        "diagnosis_hash": ref, "event_at": moment,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False,
                                sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())
    return {"recorded": True, "suppressed": False, "event": event,
            "record_id": record["record_id"],
            "pending": len(events) + 1, "held": len(events) + 1,
            "path": str(path),
            "renotify_interval_seconds": interval}


def flush_pending(path: str | Path,
                  sink: Callable[[str, dict, float], None],
                  now: float | None = None) -> dict:
    """保留分を順序どおり報告sinkへ預け、預けた分を消す。

    sink は AckOutbox.enqueue_edge_escalation と同形
    (event_id, metadata, now)。event_id は record_id 由来で
    決定的なため、預け入れ直後の死でも再flushは冪等である。
    sink失敗時はそこで止め、残りを保留に残す（順序を守る）。
    形式不正行は預けずに残し、件数で可視化する。
    """
    moment = time.time() if now is None else float(now)
    target = Path(path).expanduser()
    events, malformed = pending_events(target)
    if not events:
        return {"flushed": 0, "remaining": 0, "malformed": malformed,
                "failed": False}
    flushed = 0
    failed = False
    for record in events:
        metadata = {
            "kind": record["kind"], "state": record["state"],
            "reason_code": record["reason_code"],
            "event_at": float(record["event_at"]),
            "from_version": _clean_version(
                record.get("from_version", "")),
            "to_version": _clean_version(record.get("to_version", "")),
            "diagnosis_hash": _clean_hash(
                record.get("diagnosis_hash", "")),
        }
        event_id = f"manual-notify:{record.get('record_id', '')}"
        try:
            sink(event_id, metadata, moment)
        except Exception:
            failed = True
            break
        flushed += 1
    remaining = events[flushed:]
    if flushed:
        # 預けた分だけを消す。形式不正行は証拠として残すため、
        # 残りがある場合だけ書き戻し、無ければファイルを消す。
        if remaining or malformed:
            lines = []
            if malformed:
                try:
                    for line in target.read_text(
                            encoding="utf-8").splitlines():
                        if not line.strip():
                            continue
                        try:
                            parsed = json.loads(line)
                        except ValueError:
                            lines.append(line)
                            continue
                        if not isinstance(parsed, dict) \
                                or parsed.get("event") not in EVENTS:
                            lines.append(line)
                except OSError:
                    pass
            lines.extend(json.dumps(r, ensure_ascii=False,
                                    sort_keys=True)
                         for r in remaining)
            tmp = target.with_suffix(target.suffix + ".tmp")
            tmp.write_text("\n".join(lines) + "\n", encoding="utf-8")
            os.replace(tmp, target)
        else:
            try:
                target.unlink()
            except OSError:
                pass
    return {"flushed": flushed, "remaining": len(remaining),
            "malformed": malformed, "failed": failed}


__all__ = [
    "DEFAULT_RENOTIFY_INTERVAL_SECONDS", "ENV_NOTIFICATION_FILE",
    "ENV_RENOTIFY_INTERVAL", "EVENTS", "ManualNotifyError",
    "diagnosis_hash", "flush_pending", "notification_path",
    "pending_events", "record_event", "renotify_interval", "status",
]
