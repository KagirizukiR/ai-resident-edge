"""integration.worker: pending自動再送とack返却のワーカー（配布対象）。

責務: 時刻駆動の再送手順だけを持つ。実通信は注入されたtransportの
向こう側にあり、ack transportの契約とモックは client.ack、
HTTPクライアントは client.http_client が持つ。サーバ側へ直接渡す
直結transportは配布対象外のサーバ側に置き、ここへは持ち込まない。

- AckOutbox: Edge配送ackをSQLiteへ預かり、ゲートウェイへ返却するまで
  保持する。返却失敗はbackoffして再送し、試行上限でdead letterへ移す。
  ackはメタデータのみで本文を持たない。再起動後も未返却分が残る。
- PendingWorker.run_once(now): adapter pending再試行、egress
  pending再送、ack flushを1回ずつ回す。常駐ループは持たず、
  呼び出し側（タイマー・観測）が回す。
"""
from __future__ import annotations

import json
import threading
from dataclasses import dataclass

from client.ack import AckTransport, MockAckTransport
from shared.storage import connect, migrate
from shared.wire import SHADOW_DECISION_ACK_STATUS

__all__ = ["AckFlushResult", "AckOutbox", "AckTransport",
           "MockAckTransport", "PendingWorker"]


@dataclass(frozen=True)
class AckFlushResult:
    sent: int = 0
    retried: int = 0
    dead_lettered: int = 0


class AckOutbox:
    def __init__(self, db_path: str = ":memory:", *,
                 max_attempts: int = 5,
                 backoff_base_seconds: float = 30.0) -> None:
        self._max_attempts = max_attempts
        self._backoff_base = backoff_base_seconds
        self._lock = threading.Lock()
        self._conn = connect(db_path)
        with self._lock:
            migrate(self._conn, [(1, [
                "CREATE TABLE IF NOT EXISTS ack_outbox ("
                " request_id TEXT PRIMARY KEY,"
                " ok INTEGER NOT NULL, status TEXT NOT NULL,"
                " attempts INTEGER NOT NULL DEFAULT 0,"
                " send_attempts INTEGER NOT NULL DEFAULT 0,"
                " next_attempt_at REAL NOT NULL DEFAULT 0,"
                " state TEXT NOT NULL DEFAULT 'pending',"
                " last_error TEXT NOT NULL DEFAULT '')",
            ]), (2, [
                # 影武者判断報告のメタデータ（第266波）。kind /
                # status / reason_code / 時刻 / guard_passed だけを
                # JSONで持ち、本文・宛先・回答者は入れない。
                "ALTER TABLE ack_outbox ADD COLUMN"
                " metadata_json TEXT NOT NULL DEFAULT ''",
            ])], namespace="integration.ack_outbox")

    def enqueue(self, request_id: str, ok: bool, status: str,
                attempts: int, now: float) -> None:
        """adapterのack_sinkとしてそのまま渡せる形。重複enqueueは無視。"""
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO ack_outbox"
                "(request_id, ok, status, attempts, next_attempt_at)"
                " VALUES (?, ?, ?, ?, ?)",
                (request_id, int(ok), status, int(attempts), float(now)))
            self._conn.commit()

    def enqueue_shadow_decision(self, decision_id: str,
                                metadata: dict, now: float) -> None:
        """影武者判断報告を預ける。重複enqueueは無視（冪等）。

        request_id は "shadow-decision:<判断ID>" とし、配送ackと
        主キーで衝突させない。記録するか否かはCore側の単一設定
        （core.shadow_probe.enabled）が決める。
        """
        clean = {
            "kind": str(metadata.get("kind", "")),
            "status": str(metadata.get("status", "")),
            "reason_code": str(metadata.get("reason_code", "") or ""),
            "event_at": float(metadata.get("event_at", 0.0)),
            "detected_at": float(metadata.get("detected_at", 0.0)),
            "guard_passed": bool(metadata.get("guard_passed", False)),
        }
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO ack_outbox"
                "(request_id, ok, status, attempts, next_attempt_at,"
                " metadata_json) VALUES (?, 1, ?, 0, ?, ?)",
                (f"shadow-decision:{decision_id}",
                 SHADOW_DECISION_ACK_STATUS, float(now),
                 json.dumps(clean, ensure_ascii=False, sort_keys=True)))
            self._conn.commit()

    def pending_count(self) -> int:
        with self._lock:
            return int(self._conn.execute(
                "SELECT COUNT(*) FROM ack_outbox WHERE state = 'pending'"
            ).fetchone()[0])

    def dead_letters(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT request_id, ok, status, attempts, send_attempts,"
                " last_error FROM ack_outbox WHERE state = 'dead_letter'"
            ).fetchall()
        return [{"request_id": r[0], "ok": bool(r[1]), "status": r[2],
                 "attempts": int(r[3]), "send_attempts": int(r[4]),
                 "last_error": r[5]} for r in rows]

    def flush(self, transport: AckTransport, now: float) -> AckFlushResult:
        """期限が来たackを送る。失敗はbackoff、上限でdead letter。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT request_id, ok, status, attempts, send_attempts,"
                " metadata_json"
                " FROM ack_outbox WHERE state = 'pending'"
                " AND next_attempt_at <= ? ORDER BY next_attempt_at",
                (float(now),)).fetchall()
        sent = retried = dead = 0
        for (request_id, ok, status, attempts, send_attempts,
             metadata_json) in rows:
            payload = {"request_id": request_id, "ok": bool(ok),
                       "status": status, "attempts": int(attempts),
                       "now": float(now)}
            if metadata_json:
                try:
                    payload["metadata"] = json.loads(metadata_json)
                except ValueError:
                    payload["metadata"] = {}
            try:
                transport.send_ack(payload)
            except Exception as exc:
                send_attempts = int(send_attempts) + 1
                if send_attempts >= self._max_attempts:
                    self._update(request_id, state="dead_letter",
                                 send_attempts=send_attempts,
                                 next_attempt_at=float(now),
                                 last_error=type(exc).__name__)
                    dead += 1
                else:
                    next_at = float(now) + self._backoff_base * (
                        2 ** (send_attempts - 1))
                    self._update(request_id, state="pending",
                                 send_attempts=send_attempts,
                                 next_attempt_at=next_at,
                                 last_error=type(exc).__name__)
                    retried += 1
                continue
            self._update(request_id, state="sent",
                         send_attempts=int(send_attempts) + 1,
                         next_attempt_at=float(now), last_error="")
            sent += 1
        return AckFlushResult(sent=sent, retried=retried,
                              dead_lettered=dead)

    def _update(self, request_id: str, *, state: str, send_attempts: int,
                next_attempt_at: float, last_error: str) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE ack_outbox SET state = ?, send_attempts = ?,"
                " next_attempt_at = ?, last_error = ?"
                " WHERE request_id = ?",
                (state, send_attempts, next_attempt_at, last_error,
                 request_id))
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()


class PendingWorker:
    """adapter pending、egress pending、ack outboxを時刻駆動で回す。"""

    def __init__(self, adapter, egress, ack_outbox: AckOutbox,
                 ack_transport: AckTransport,
                 on_pending_result=None) -> None:
        self._adapter = adapter
        self._egress = egress
        self._ack_outbox = ack_outbox
        self._ack_transport = ack_transport
        # pending再試行で確定した最終判断の通知先（Edge台帳・ログ）。
        # core_unavailable の再退避も含めて渡し、記録可否は
        # 受け側が決める（判断台帳へは最終判断だけを書く）。
        self._on_pending_result = on_pending_result

    def run_once(self, now: float) -> dict:
        pending_results = self._adapter.retry_pending(now)
        if self._on_pending_result is not None:
            for result in pending_results:
                try:
                    self._on_pending_result(result, now)
                except Exception:
                    pass  # 記録失敗で再送手順を止めない
        egress_results = self._egress.retry_pending(now)
        # egress再送で配送成立した分はadapterの活動計上へ照合する
        # （配送直後落下・再送成立のどちらも1回だけ数える）。
        reconcile = getattr(self._adapter, "reconcile_delivered", None)
        activity_reconciled = bool(reconcile(now)) if reconcile else True
        # egress再送で生じたackも返却対象に含める。
        for ack in egress_results:
            self._ack_outbox.enqueue(ack.idempotency_key, ack.ok,
                                     ack.status, ack.attempts, now)
        flush = self._ack_outbox.flush(self._ack_transport, now)
        return {
            "pending_retried": len(pending_results),
            "pending_statuses": [r.status for r in pending_results],
            "egress_retried": len(egress_results),
            "egress_statuses": [a.status for a in egress_results],
            "ack_sent": flush.sent,
            "ack_retried": flush.retried,
            "ack_dead_lettered": flush.dead_lettered,
            "activity_reconciled": activity_reconciled,
        }
