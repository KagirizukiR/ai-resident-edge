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
  呼び出し側（タイマー・観測）が回す。429 dead letter自動再送
  （第290波、暫定実装・判断10未承認、既定無効）が注入された
  時だけ、egress再送の直前にその判定を1回呼び、再送へ戻した
  分を同じ周期のretry_pendingで送る。注入可否・ゲート状態の
  判定は常駐入口とdead letter整理経路が持ち、ここは順序だけ
  を所有する。
- EdgeEscalationReporter: Edge側でしか観測できない事象
  （Gateway切断・候補抽出停止・heartbeat送信劣化・権限不足・
  Core到達不可・dead letter滞留・固定事実予算超過）の状態遷移
  だけを ack outbox へ預ける（第273波）。kind・理由コード・
  時刻のみで、本文・宛先・個人情報・件数は運ばない。記録可否は
  Core側単一設定（core.shadow_probe.enabled）が決める。
"""
from __future__ import annotations

import json
import re
import threading
from dataclasses import dataclass

from client.ack import AckTransport, MockAckTransport
from shared.storage import connect, migrate
from shared.wire import (DEAD_LETTER_AUDIT_ACK_STATUS,
                         DEAD_LETTER_AUDIT_REQUEST_PREFIX,
                         EDGE_ESCALATION_ACK_STATUS,
                         EDGE_ESCALATION_KINDS,
                         EDGE_ESCALATION_REASON_CODES,
                         EDGE_ESCALATION_RESOLVED_REASON,
                         EDGE_ESCALATION_STATES,
                         SHADOW_DECISION_ACK_STATUS)

__all__ = ["AckFlushResult", "AckOutbox", "AckTransport",
           "EdgeEscalationReporter", "MockAckTransport",
           "PendingWorker"]


_VERSION = re.compile(r"^[0-9A-Za-z][0-9A-Za-z.+\-]{0,31}$")
_DIAGNOSIS_HASH = re.compile(r"^[0-9a-f]{64}$")


def _clean_version(value) -> str:
    """版文字列の形式検証（第319波）。不正・自由文は落とす。"""
    text = str(value or "").strip()
    return text if _VERSION.match(text) else ""


def _clean_diagnosis_hash(value) -> str:
    """診断参照hashの形式検証（第319波）。64桁hex以外は落とす。"""
    text = str(value or "").strip().lower()
    return text if _DIAGNOSIS_HASH.match(text) else ""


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
            ]), (3, [
                # dead letter整理（第274波）の再送上限・間隔と
                # 滞留開始時刻（一覧の最古時刻判定用）。
                "ALTER TABLE ack_outbox ADD COLUMN requeue_count"
                " INTEGER NOT NULL DEFAULT 0",
                "ALTER TABLE ack_outbox ADD COLUMN last_requeue_at"
                " REAL NOT NULL DEFAULT 0",
                "ALTER TABLE ack_outbox ADD COLUMN dead_letter_at"
                " REAL NOT NULL DEFAULT 0",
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

    def enqueue_edge_escalation(self, event_id: str,
                                metadata: dict, now: float) -> None:
        """Edge側事象報告を預ける。重複enqueueは無視（冪等）。

        request_id は "edge-escalation:<事象ID>" とし、配送ack・
        判断報告と主キーで衝突させない。metadata は kind / state /
        reason_code / event_at と、manual_required通知接続
        （第319波）の最小追加分（from_version / to_version /
        diagnosis_hash、形式検証を通った分だけ）へ絞る。
        列挙強制はCore記録
        時点でも行う（ここでは値をそのまま運び、未知kindを
        黙って書き換えない）。記録するか否かはCore側の単一設定
        （core.shadow_probe.enabled）が決める。
        """
        clean = {
            "kind": str(metadata.get("kind", "")),
            "state": str(metadata.get("state", "")),
            "reason_code": str(metadata.get("reason_code", "") or ""),
            "event_at": float(metadata.get("event_at", 0.0)),
        }
        # 追加分は値がある時だけ入れる（既存kindの4字段形を保つ）。
        for key, cleaner in (("from_version", _clean_version),
                             ("to_version", _clean_version),
                             ("diagnosis_hash",
                              _clean_diagnosis_hash)):
            value = cleaner(metadata.get(key, ""))
            if value:
                clean[key] = value
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO ack_outbox"
                "(request_id, ok, status, attempts, next_attempt_at,"
                " metadata_json) VALUES (?, 1, ?, 0, ?, ?)",
                (f"edge-escalation:{event_id}",
                 EDGE_ESCALATION_ACK_STATUS, float(now),
                 json.dumps(clean, ensure_ascii=False, sort_keys=True)))
            self._conn.commit()

    def enqueue_dead_letter_audit(self, metadata: dict,
                                  now: float) -> None:
        """dead letter整理監査の要約を預ける（第275波）。

        request_id は直近hash・監査件数・verify結果・報告時刻で
        作る。同じ要約の再報告も新しい観測として届ける必要が
        ある（監査末尾切り捨て後の再報告が過去の同一要約と
        衝突すると、Core側の件数後退検知が成立しない）。要約は
        事象でなく状態同期であり、次の整理・verifyが最新要約で
        報告し直すため、dead letter化した要約ackは滞留として
        数えず、次回報告がそのまま置き換える。
        滞留（dead_letter_backlog）の件数にも含めない。含めると
        整理のたびに生まれる要約ack自体が滞留を解消不能にする
        ためである。metadata は
        件数・直近hash・verify結果・時刻だけへ絞る（監査本文・
        運用者名・対象キーは運ばない）。記録するか否かはCore側
        単一設定（core.shadow_probe.enabled）が決める。
        """
        clean = {
            "audit_count": int(metadata.get("audit_count", 0)),
            "chained_count": int(metadata.get("chained_count", 0)),
            "legacy_count": int(metadata.get("legacy_count", 0)),
            "head_hash": str(metadata.get("head_hash", "") or ""),
            "verify_code": str(metadata.get("verify_code", "") or ""),
            "event_at": float(now),
        }
        request_id = (
            f"{DEAD_LETTER_AUDIT_REQUEST_PREFIX}"
            f"{clean['head_hash'] or 'none'}:{clean['audit_count']}:"
            f"{clean['verify_code']}:"
            f"{int(round(float(now) * 1000))}")
        with self._lock:
            self._conn.execute(
                "INSERT INTO ack_outbox"
                "(request_id, ok, status, attempts, next_attempt_at,"
                " metadata_json) VALUES (?, 1, ?, 0, ?, ?)"
                " ON CONFLICT(request_id) DO UPDATE SET"
                " state = 'pending', send_attempts = 0,"
                " next_attempt_at = excluded.next_attempt_at,"
                " metadata_json = excluded.metadata_json,"
                " dead_letter_at = 0"
                " WHERE ack_outbox.state IN"
                " ('dead_letter', 'discarded')",
                (request_id, DEAD_LETTER_AUDIT_ACK_STATUS, float(now),
                 json.dumps(clean, ensure_ascii=False, sort_keys=True)))
            self._conn.commit()

    def pending_count(self) -> int:
        with self._lock:
            return int(self._conn.execute(
                "SELECT COUNT(*) FROM ack_outbox WHERE state = 'pending'"
            ).fetchone()[0])

    def dead_letters(self) -> list[dict]:
        """滞留として数えるdead letter ack（監査要約ackは除く）。

        監査要約は状態同期であり次の整理・verifyで再報告・復活
        するため、滞留件数へ含めると整理自体が滞留を解消不能に
        する（第275波）。要約ackの状態は
        dead_letter_audit_report_state で別途可視化する。
        """
        with self._lock:
            rows = self._conn.execute(
                "SELECT request_id, ok, status, attempts, send_attempts,"
                " last_error, dead_letter_at, next_attempt_at,"
                " requeue_count FROM ack_outbox"
                " WHERE state = 'dead_letter' AND status != ?"
                " ORDER BY dead_letter_at, rowid",
                (DEAD_LETTER_AUDIT_ACK_STATUS,)
            ).fetchall()
        return [{"request_id": r[0], "ok": bool(r[1]), "status": r[2],
                 "attempts": int(r[3]), "send_attempts": int(r[4]),
                 "last_error": r[5],
                 # 移行前に滞留した分はdead_letter_atが0のため、
                 # dead letter化時に書いたnext_attempt_atで代用する。
                 "dead_letter_at": float(r[6] or r[7] or 0.0),
                 "requeue_count": int(r[8] or 0)} for r in rows]

    def dead_letter_audit_report_state(self) -> dict:
        """監査要約ackの直近状態（滞留件数とは別に可視化する）。"""
        with self._lock:
            row = self._conn.execute(
                "SELECT state, COUNT(*) FROM ack_outbox"
                " WHERE status = ? GROUP BY state"
                " ORDER BY state",
                (DEAD_LETTER_AUDIT_ACK_STATUS,)).fetchall()
        return {r[0]: int(r[1]) for r in row}

    def requeue_dead_letter(
            self, request_id: str, now: float, *,
            max_requeues: int = 3,
            min_interval_seconds: float = 60.0) -> dict:
        """dead letter ackを同じrequest_idのままpendingへ戻す。

        実送信は既存の flush が行う。request_idが主キーのまま
        変わらないため、Core側で二重に数えられることはない
        （事象報告・判断報告も同じ冪等キーで届く）。再送回数
        上限と最小間隔を超えた分は拒否する。
        戻り値: {"ok": bool, "code": 理由コード}
        """
        with self._lock:
            row = self._conn.execute(
                "SELECT state, requeue_count, last_requeue_at"
                " FROM ack_outbox WHERE request_id = ?",
                (request_id,)).fetchone()
            if row is None:
                return {"ok": False, "code": "not_found"}
            if row[0] != "dead_letter":
                return {"ok": False, "code": "not_dead_letter"}
            if int(row[1] or 0) >= int(max_requeues):
                return {"ok": False, "code": "requeue_limit"}
            last = float(row[2] or 0.0)
            if last > 0 and now - last < float(min_interval_seconds):
                return {"ok": False, "code": "requeue_too_soon"}
            self._conn.execute(
                "UPDATE ack_outbox SET state = 'pending',"
                " send_attempts = 0, next_attempt_at = ?,"
                " requeue_count = requeue_count + 1,"
                " last_requeue_at = ?, dead_letter_at = 0"
                " WHERE request_id = ? AND state = 'dead_letter'",
                (float(now), float(now), request_id))
            self._conn.commit()
            return {"ok": True, "code": "requeued"}

    def discard_dead_letter(self, request_id: str,
                            now: float) -> dict:
        """dead letter ackを破棄する。metadataも消去し墓標だけ残す。

        request_idの墓標（state=discarded）を保持するため、同じ
        ackが再enqueueされても主キー衝突で復活しない。
        戻り値: {"ok": bool, "code": 理由コード}
        """
        with self._lock:
            row = self._conn.execute(
                "SELECT state FROM ack_outbox WHERE request_id = ?",
                (request_id,)).fetchone()
            if row is None:
                return {"ok": False, "code": "not_found"}
            if row[0] != "dead_letter":
                return {"ok": False, "code": "not_dead_letter"}
            self._conn.execute(
                "UPDATE ack_outbox SET state = 'discarded',"
                " metadata_json = '', next_attempt_at = ?"
                " WHERE request_id = ? AND state = 'dead_letter'",
                (float(now), request_id))
            self._conn.commit()
            return {"ok": True, "code": "discarded"}

    def flush(self, transport: AckTransport, now: float) -> AckFlushResult:
        """期限が来たackを送る。失敗はbackoff、上限でdead letter。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT request_id, ok, status, attempts, send_attempts,"
                " metadata_json"
                " FROM ack_outbox WHERE state = 'pending'"
                " AND next_attempt_at <= ?"
                " ORDER BY next_attempt_at, rowid",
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
                                 last_error=type(exc).__name__,
                                 dead_letter_at=float(now))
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
                next_attempt_at: float, last_error: str,
                dead_letter_at: float | None = None) -> None:
        with self._lock:
            if dead_letter_at is None:
                self._conn.execute(
                    "UPDATE ack_outbox SET state = ?, send_attempts = ?,"
                    " next_attempt_at = ?, last_error = ?"
                    " WHERE request_id = ?",
                    (state, send_attempts, next_attempt_at, last_error,
                     request_id))
            else:
                self._conn.execute(
                    "UPDATE ack_outbox SET state = ?, send_attempts = ?,"
                    " next_attempt_at = ?, last_error = ?,"
                    " dead_letter_at = ? WHERE request_id = ?",
                    (state, send_attempts, next_attempt_at, last_error,
                     float(dead_letter_at), request_id))
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()


class EdgeEscalationReporter:
    """Edge側事象の状態遷移だけをack outboxへ預ける（第273波）。

    kindごとの現在状態（activeか否か）をメモリに持ち、遷移した
    時だけ報告する。継続中の再観測・未発生の解消は報告しない
    （二重報告の重複排除の第一段。Core側でも未解消の再報告は
    duplicateとして二重に数えないため、Edge再起動で状態が
    消えて再報告しても台帳は増えない）。
    kind・理由コードは shared.wire の列挙で検証し、列挙外は
    預けず失敗件数で可視化する。預け入れ失敗で検知側の処理は
    止めず、失敗件数を数える（判断報告と同じ既存契約）。
    本文・宛先・個人情報・件数は受け取らない。
    """

    def __init__(self, sink) -> None:
        # sink: AckOutbox.enqueue_edge_escalation と同形
        # (event_id, metadata, now) -> None
        self._sink = sink
        self._active: set[str] = set()
        self._seq = 0
        self._lock = threading.Lock()
        self.report_failures = 0
        self.reports_enqueued = 0

    def observe(self, kind: str, active: bool, reason_code: str,
                now: float) -> bool:
        """事象の現在状態を観測し、遷移時だけ報告する。

        active=True の reason_code は kind に対応する列挙値、
        active=False（解消）は理由を問わず "recovered" として
        報告する。報告を預けたら True。
        """
        return self._report(kind, active, reason_code, now,
                            transition_only=True)

    def report_state(self, kind: str, active: bool, reason_code: str,
                     now: float) -> bool:
        """遷移でなくても現在状態を1回報告する（第274波）。

        用途は再起動直後のdead_letter_backlog照合だけである。
        停止中に整理CLIで滞留を解消した場合、reporterのメモリ
        状態は消えているため遷移としては観測できず、Core側の
        未解消escalationが残り続ける。滞留0を明示報告すれば
        Coreは解消を記録し、未追跡ならduplicateとして捨てる
        （第273波のCore側重複排除）ため、誤って解消を作らない。
        """
        return self._report(kind, active, reason_code, now,
                            transition_only=False)

    def _report(self, kind: str, active: bool, reason_code: str,
                now: float, *, transition_only: bool) -> bool:
        state = "active" if active else "resolved"
        reason = str(reason_code or "") if active else \
            EDGE_ESCALATION_RESOLVED_REASON
        with self._lock:
            if kind not in EDGE_ESCALATION_KINDS or \
                    state not in EDGE_ESCALATION_STATES or \
                    (active and reason not in
                     EDGE_ESCALATION_REASON_CODES[kind]):
                self.report_failures += 1
                return False
            if transition_only and active == (kind in self._active):
                return False  # 遷移なし（継続・未発生の解消）
            self._seq += 1
            event_id = (f"{kind}:{state}:"
                        f"{int(round(float(now) * 1000))}:{self._seq}")
            try:
                self._sink(event_id, {
                    "kind": kind, "state": state,
                    "reason_code": reason,
                    "event_at": float(now)}, float(now))
            except Exception:
                self.report_failures += 1
                return False
            if active:
                self._active.add(kind)
            else:
                self._active.discard(kind)
            self.reports_enqueued += 1
            return True

    def active_kinds(self) -> list[str]:
        with self._lock:
            return sorted(self._active)

    def status(self) -> dict:
        with self._lock:
            return {"active": sorted(self._active),
                    "reports_enqueued": self.reports_enqueued,
                    "report_failures": self.report_failures}


class PendingWorker:
    """adapter pending、egress pending、ack outboxを時刻駆動で回す。"""

    def __init__(self, adapter, egress, ack_outbox: AckOutbox,
                 ack_transport: AckTransport,
                 on_pending_result=None,
                 escalation_reporter: EdgeEscalationReporter | None
                 = None,
                 dead_letter_auto_resend=None) -> None:
        self._adapter = adapter
        self._egress = egress
        self._ack_outbox = ack_outbox
        self._ack_transport = ack_transport
        # pending再試行で確定した最終判断の通知先（Edge台帳・ログ）。
        # core_unavailable の再退避も含めて渡し、記録可否は
        # 受け側が決める（判断台帳へは最終判断だけを書く）。
        self._on_pending_result = on_pending_result
        # Edge側事象escalation報告（第273波、任意）。run_once の
        # 結果から core_unavailable / dead_letter_backlog の
        # 状態遷移を観測する。未注入なら従来どおり報告しない。
        self._escalation_reporter = escalation_reporter
        # 429 dead letter自動再送（第290波、任意注入）。未注入
        # （既定無効・REST送信無効）では従来どおり運用者整理のみ。
        self._dead_letter_auto_resend = dead_letter_auto_resend
        # 起動後最初の滞留観測で1回だけ照合報告する（第274波）。
        self._backlog_reconciled = False

    def run_once(self, now: float) -> dict:
        pending_results = self._adapter.retry_pending(now)
        if self._on_pending_result is not None:
            for result in pending_results:
                try:
                    self._on_pending_result(result, now)
                except Exception:
                    pass  # 記録失敗で再送手順を止めない
        auto_resend = None
        if self._dead_letter_auto_resend is not None:
            # adapter再試行で新たに429を踏んだ分も含め、ゲート
            # 状態が最新の時点で判定する。失敗しても再送手順は
            # 止めず、結果欄へ理由コードだけを残す。
            try:
                auto_resend = self._dead_letter_auto_resend(now)
            except Exception as exc:
                auto_resend = {"ok": False, "succeeded": 0,
                               "code": type(exc).__name__}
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
        self._observe_escalations(pending_results, flush, now)
        return {
            "pending_retried": len(pending_results),
            "pending_statuses": [r.status for r in pending_results],
            "egress_retried": len(egress_results),
            "egress_statuses": [a.status for a in egress_results],
            "ack_sent": flush.sent,
            "ack_retried": flush.retried,
            "ack_dead_lettered": flush.dead_lettered,
            "activity_reconciled": activity_reconciled,
            "dead_letter_auto_resend": auto_resend,
        }


    def _observe_escalations(self, pending_results, flush,
                             now: float) -> None:
        """core_unavailable / dead_letter_backlog の遷移を観測する。

        core_unavailable: pending再試行でもCoreへ到達できない間
        active。pendingが空になり、かつack flushが実際に1件以上
        Coreへ届いた（到達可能性の実証）時だけ解消する。flush
        対象が無いだけでは解消とみなさない（Core停止中でも
        ack滞留が無ければ空になるため）。
        dead_letter_backlog: egress / ack outbox / adapter
        pending の dead letter が1件でもあれば active。滞留は
        自動では消えないため、解消は件数が0に戻った時だけ
        （運用側の再投入・整理後）である。
        観測・報告の失敗で再送手順は止めない。
        """
        reporter = self._escalation_reporter
        if reporter is None:
            return
        try:
            core_down = any(
                r.status == "core_unavailable"
                for r in pending_results) or \
                self._adapter.pending_count > 0
            if core_down:
                reporter.observe("core_unavailable", True,
                                 "core_unavailable", now)
            elif flush.sent > 0:
                reporter.observe("core_unavailable", False,
                                 "recovered", now)
            backlog = (
                len(self._egress.dead_letters())
                + len(self._ack_outbox.dead_letters())
                + len(self._adapter.pending_dead_letters()))
            if not self._backlog_reconciled:
                self._backlog_reconciled = True
                if backlog == 0 and "dead_letter_backlog" not in \
                        reporter.active_kinds():
                    # 停止中に整理されて解消した滞留のescalationを
                    # Core側で閉じるための照合報告（未追跡なら
                    # Coreがduplicateとして捨てる）。
                    reporter.report_state(
                        "dead_letter_backlog", False, "recovered", now)
                    return
            reporter.observe("dead_letter_backlog", backlog > 0,
                             "dead_letter_backlog", now)
        except Exception:
            pass  # 報告失敗で再送手順を止めない
