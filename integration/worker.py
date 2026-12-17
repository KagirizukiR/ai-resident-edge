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

import threading
from dataclasses import dataclass

from client.ack import AckTransport, MockAckTransport
from shared.storage import connect, migrate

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
                "SELECT request_id, ok, status, attempts, send_attempts"
                " FROM ack_outbox WHERE state = 'pending'"
                " AND next_attempt_at <= ? ORDER BY next_attempt_at",
                (float(now),)).fetchall()
        sent = retried = dead = 0
        for request_id, ok, status, attempts, send_attempts in rows:
            payload = {"request_id": request_id, "ok": bool(ok),
                       "status": status, "attempts": int(attempts),
                       "now": float(now)}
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
                 ack_transport: AckTransport) -> None:
        self._adapter = adapter
        self._egress = egress
        self._ack_outbox = ack_outbox
        self._ack_transport = ack_transport

    def run_once(self, now: float) -> dict:
        pending_results = self._adapter.retry_pending(now)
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
