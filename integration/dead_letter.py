"""integration.dead_letter: dead letter滞留の整理経路（配布対象）。

第273波でdead_letter_backlogの発生・解消はescalation報告へ
接続したが、滞留そのものを整理する経路が無く、運用側が
再投入・整理して件数を0に戻す手段が無かった（残件1）。また
Core長期停止では事象報告ack自体がdead letter化し得た（残件2）。
本モジュールはその整理経路を持つ。

滞留の種別と保存形式（原本確認に基づく）:
- egress: edge.egress outbox（SQLite、status=dead_letter）。
  指示本文を含むため一覧には出さない。再送は冪等キー維持で
  pendingへ戻し、実送信は既存PendingWorker経路。期限切れ指示は
  expires_atが署名対象で延ばせないため再送を拒否し破棄へ回す。
- ack: integration.worker ack_outbox（SQLite、
  state=dead_letter）。メタデータのみ。再送はrequest_id維持で
  pendingへ戻し、実送信は既存flush。事象報告ackの滞留も
  ここから再送でき、Core復旧後にescalationが届く。
- pending: adapterが試行上限で放棄した候補の墓標。候補本文・
  文脈は保持しておらず、最終判断（pending_dead_letter）も
  確定済みのため再送はできない（再判定は二重判断になる）。
  破棄のみ可能。従来メモリ保持だった墓標を本モジュールの
  テーブルへ永続化し、再起動後・別プロセスからも整理できる。

整理操作の契約:
- 一覧は種別・件数・最古時刻・理由コード（と対象キー・試行
  回数等のメタデータ）だけ。本文・宛先は表示しない。
- 再送・破棄は運用者の明示操作のみ。運用者名と理由コード
  （列挙）が必須で、自由文の理由は受け付けない。
- 再送には回数上限と最小間隔がある（所有モジュールが強制）。
- 破棄は本文・metadataを消去し、冪等キー／request_idの墓標
  だけ残して再投稿・復活を防ぐ。
- 全操作を監査テーブルへ記録する（誰が・いつ・何件・理由・
  結果コード。本文・対象キーは記録しない）。
- 整理後に滞留を数え直し、dead_letter_backlogの状態遷移を
  reporterへ観測させる。件数が0になればresolved報告が
  ack outboxへ預けられ、第273波の経路でCoreへ届く。
  別プロセス（整理CLI）で整理した分は、常駐側の
  PendingWorker観測（egressはDB同期、ack・pending墓標は
  DB直読）が拾って同じくresolvedへ遷移させる。
"""
from __future__ import annotations

import threading

from shared.storage import connect, migrate

__all__ = ["DEAD_LETTER_KINDS", "DISCARD_REASON_CODES",
           "MAX_REQUEUES", "MIN_REQUEUE_INTERVAL_SECONDS",
           "RESEND_REASON_CODES", "DeadLetterOps", "DeadLetterStore"]

DEAD_LETTER_KINDS = ("egress", "ack", "pending")

# 再送・破棄の理由コード列挙。自由文は監査へ残さない。
RESEND_REASON_CODES = (
    "core_recovered", "gateway_recovered",
    "transient_failure_cleared", "operator_retry")
DISCARD_REASON_CODES = (
    "stale_expired", "superseded", "no_longer_needed",
    "duplicate_confirmed")

# 再送上限・最小間隔。運用者操作でも配送先・Coreを無制限に
# 叩かないための機械的上限であり、CLI引数では緩められない。
MAX_REQUEUES = 3
MIN_REQUEUE_INTERVAL_SECONDS = 60.0


class DeadLetterStore:
    """pending墓標と整理監査の所有テーブル（同一edge.db）。"""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._lock = threading.Lock()
        self._conn = connect(db_path)
        with self._lock:
            migrate(self._conn, [(1, [
                "CREATE TABLE IF NOT EXISTS pending_dead_letters ("
                " event_id TEXT PRIMARY KEY,"
                " attempts INTEGER NOT NULL DEFAULT 0,"
                " reason TEXT NOT NULL DEFAULT '',"
                " at REAL NOT NULL DEFAULT 0)",
                "CREATE TABLE IF NOT EXISTS dead_letter_audit ("
                " id INTEGER PRIMARY KEY AUTOINCREMENT,"
                " at REAL NOT NULL, operator TEXT NOT NULL,"
                " action TEXT NOT NULL, kind TEXT NOT NULL,"
                " target_count INTEGER NOT NULL,"
                " reason_code TEXT NOT NULL,"
                " result_code TEXT NOT NULL)",
            ])], namespace="integration.dead_letter")

    # -- pending墓標 ---------------------------------------------------
    def add_pending_dead(self, event_id: str, attempts: int,
                         reason: str, at: float) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO pending_dead_letters"
                "(event_id, attempts, reason, at) VALUES (?, ?, ?, ?)",
                (str(event_id), int(attempts), str(reason), float(at)))
            self._conn.commit()

    def pending_dead_letters(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT event_id, attempts, reason, at"
                " FROM pending_dead_letters ORDER BY at, event_id"
            ).fetchall()
        return [{"event_id": r[0], "attempts": int(r[1]),
                 "reason": r[2], "at": float(r[3])} for r in rows]

    def discard_pending_dead(self, event_id: str) -> bool:
        with self._lock:
            cursor = self._conn.execute(
                "DELETE FROM pending_dead_letters WHERE event_id = ?",
                (str(event_id),))
            self._conn.commit()
            return cursor.rowcount > 0

    # -- 監査 ----------------------------------------------------------
    def record_audit(self, *, at: float, operator: str, action: str,
                     kind: str, target_count: int, reason_code: str,
                     result_code: str) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO dead_letter_audit"
                "(at, operator, action, kind, target_count,"
                " reason_code, result_code) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (float(at), str(operator), str(action), str(kind),
                 int(target_count), str(reason_code), str(result_code)))
            self._conn.commit()

    def audit_log(self, limit: int = 100) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT at, operator, action, kind, target_count,"
                " reason_code, result_code FROM dead_letter_audit"
                " ORDER BY id DESC LIMIT ?",
                (max(1, int(limit)),)).fetchall()
        return [{"at": float(r[0]), "operator": r[1], "action": r[2],
                 "kind": r[3], "target_count": int(r[4]),
                 "reason_code": r[5], "result_code": r[6]}
                for r in reversed(rows)]

    def close(self) -> None:
        with self._lock:
            self._conn.close()


class DeadLetterOps:
    """滞留の一覧・再送・破棄・監査を束ねる運用経路。

    egress / ack_outbox は所有モジュールの実物（常駐側でも
    整理CLI側でもよい。どちらも同じDBを指す）。store は
    pending墓標と監査の所有者。reporter は任意で、注入時は
    整理直後に滞留遷移を観測させる（常駐側）。未注入
    （整理CLI）では常駐側PendingWorkerの次回観測が拾う。
    """

    def __init__(self, egress, ack_outbox, store: DeadLetterStore,
                 reporter=None) -> None:
        self._egress = egress
        self._ack_outbox = ack_outbox
        self._store = store
        self._reporter = reporter

    # -- 一覧 ----------------------------------------------------------
    def list(self, now: float, kind: str | None = None) -> dict:
        """種別ごとの滞留メタデータ。本文・宛先は含めない。"""
        kinds = (kind,) if kind else DEAD_LETTER_KINDS
        for name in kinds:
            if name not in DEAD_LETTER_KINDS:
                raise ValueError(f"unknown dead letter kind: {name}")
        result: dict[str, dict] = {}
        for name in kinds:
            items = self._items(name, now)
            reason_codes: dict[str, int] = {}
            for item in items:
                code = item["reason_code"] or "unknown"
                reason_codes[code] = reason_codes.get(code, 0) + 1
            result[name] = {
                "count": len(items),
                "oldest_at": min((i["at"] for i in items),
                                 default=None),
                "reason_codes": reason_codes,
                "items": items,
            }
        return result

    def summary(self, now: float) -> dict:
        """status表示用。種別・件数・最古時刻・理由コードのみ。"""
        listing = self.list(now)
        return {
            "total": sum(v["count"] for v in listing.values()),
            "kinds": {name: {"count": v["count"],
                              "oldest_at": v["oldest_at"],
                              "reason_codes": v["reason_codes"]}
                      for name, v in listing.items()},
        }

    def backlog_count(self, now: float) -> int:
        return int(self.summary(now)["total"])

    def _items(self, kind: str, now: float) -> list[dict]:
        if kind == "egress":
            return self._egress.dead_letter_records(now)
        if kind == "ack":
            return [{
                "key": row["request_id"],
                "at": float(row["dead_letter_at"]),
                "attempts": int(row["send_attempts"]),
                "reason_code": str(row["last_error"] or row["status"]),
                "requeue_count": int(row["requeue_count"]),
                "status": str(row["status"]),
            } for row in self._ack_outbox.dead_letters()]
        return [{
            "key": row["event_id"],
            "at": float(row["at"]),
            "attempts": int(row["attempts"]),
            "reason_code": str(row["reason"]),
            "requeue_count": 0,
            "resendable": False,
        } for row in self._store.pending_dead_letters()]

    # -- 再送・破棄 ------------------------------------------------------
    def resend(self, kind: str, key: str | None, *, operator: str,
               reason_code: str, now: float) -> dict:
        """滞留を再送経路へ戻す。key=None はその種別の全件。

        実送信は行わない（egressはPendingWorkerのretry_pending、
        ackはflushが送る）。pending墓標は再送不可として拒否する。
        """
        self._validate(kind, operator, reason_code,
                       RESEND_REASON_CODES)
        return self._apply("resend", kind, key, operator=operator,
                           reason_code=reason_code, now=now)

    def discard(self, kind: str, key: str | None, *, operator: str,
                reason_code: str, now: float) -> dict:
        """滞留を破棄する。key=None はその種別の全件。

        理由コード必須（列挙外・欠落はValueErrorで拒否し、
        状態は変えない）。本文・metadataは消去され墓標が残る。
        """
        self._validate(kind, operator, reason_code,
                       DISCARD_REASON_CODES)
        return self._apply("discard", kind, key, operator=operator,
                           reason_code=reason_code, now=now)

    @staticmethod
    def _validate(kind: str, operator: str, reason_code: str,
                  allowed: tuple[str, ...]) -> None:
        if kind not in DEAD_LETTER_KINDS:
            raise ValueError(f"unknown dead letter kind: {kind}")
        operator = str(operator or "").strip()
        if not operator or len(operator) > 64 or any(
                ord(c) < 0x20 for c in operator):
            raise ValueError("operator is required (max 64 chars)")
        if reason_code not in allowed:
            raise ValueError(
                f"reason_code must be one of {allowed}: "
                f"{reason_code!r}")

    def _apply(self, action: str, kind: str, key: str | None, *,
               operator: str, reason_code: str, now: float) -> dict:
        keys = [key] if key else [
            item["key"] for item in self._items(kind, now)]
        succeeded: list[str] = []
        refused: list[dict] = []
        for target in keys:
            outcome = self._apply_one(action, kind, target, now)
            if outcome["ok"]:
                succeeded.append(target)
            else:
                refused.append({"key": target, "code": outcome["code"]})
        result_code = "ok" if not refused else (
            "partial" if succeeded else "refused")
        self._store.record_audit(
            at=now, operator=str(operator).strip(), action=action,
            kind=kind, target_count=len(succeeded),
            reason_code=reason_code, result_code=result_code)
        backlog = self.backlog_count(now)
        if self._reporter is not None:
            # 滞留が0になればresolved、残ればactive継続を観測させる
            # （遷移時だけ報告される。第273波の状態遷移）。
            self._reporter.observe(
                "dead_letter_backlog", backlog > 0,
                "dead_letter_backlog", now)
        return {"ok": not refused, "action": action, "kind": kind,
                "succeeded": len(succeeded), "refused": refused,
                "backlog_after": backlog}

    def _apply_one(self, action: str, kind: str, key: str,
                   now: float) -> dict:
        if kind == "pending":
            if action == "resend":
                # 候補本文を保持しておらず最終判断も確定済み。
                # 再判定は二重判断になるため再送は受け付けない。
                return {"ok": False, "code": "not_resendable"}
            if self._store.discard_pending_dead(key):
                return {"ok": True, "code": "discarded"}
            return {"ok": False, "code": "not_found"}
        owner = self._egress if kind == "egress" else self._ack_outbox
        if action == "resend":
            return owner.requeue_dead_letter(
                key, now, max_requeues=MAX_REQUEUES,
                min_interval_seconds=MIN_REQUEUE_INTERVAL_SECONDS)
        return owner.discard_dead_letter(key, now)

    def audit_log(self, limit: int = 100) -> list[dict]:
        return self._store.audit_log(limit)
