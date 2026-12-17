"""edge.pinned_registration: 固定事実の判定・登録・確認・解除フロー。

責務: 発言を edge.pinned_classifier で機械判定し、自動登録／確認待ち／
棄却へ振り分ける。確認待ち候補と全遷移の監査台帳を所有する。固定事実
そのものの保持は edge.memory（pin_fact / unpin_fact 公開API）だけが
行い、本モジュールは memory のテーブルへ直接触らない。

登録主体と権限:
- 本人（subject）: safety / prohibition の明示申告は自動登録。
  promise / reservation・第三者申告・否定（解除候補）は確認待ちとなり、
  本人か運用者の確認でだけ登録・解除が確定する。
- 運用者（operator）: 明示登録・確認・解除・訂正を全件行える。
- 構造化システムイベント（system、予約確定等）: 自動登録。期限必須。
- 第三者: 候補を出すだけ。登録・解除の確定はできない。

誤登録の解除手順（機械経路）:
1. 本人または運用者が unpin(fact_id, actor, reason) を呼ぶ。第三者は
   PermissionError。解除は即時で、次の文脈組立から固定事実は消える。
2. 訂正は correct(fact_id, new_text, actor, reason): 旧事実の解除と
   新事実の登録を1操作で行い、監査台帳に両方を残す。新規登録が予算
   超過等で失敗した場合は旧事実を残す（安全事実を空白にしない）。
3. 「治った」「ではない」等の否定発言は自動解除せず確認待ち候補に
   なり、本人/運用者の確認（confirm_unpin）で解除が確定する。
   誤った否定・他人の発言で安全事実が消える経路を構造的に閉じる。
4. 本人の削除請求（memory.delete_user）は固定事実も消す（保持より優先）。
   候補・監査の本文も delete_subject で消す。

確認待ち候補は期限（既定7日）で失効し、失効候補は登録できない。
監査台帳には遷移・主体・理由・本文ハッシュを残し、本文そのものは
候補行にだけ置く（削除請求で候補ごと消える）。
"""
from __future__ import annotations

import hashlib
import threading

from shared.storage import connect, migrate
from shared.wire import PINNED_FACT_CATEGORIES, confirmation_prompt

from .memory import MemoryStore
from .pinned_classifier import classify

CONFIRM_TTL_SECONDS = 7 * 86400.0
OPERATOR = "operator"
SYSTEM = "system"


def _hash(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


class PinnedFactRegistry:
    def __init__(self, memory: MemoryStore, db_path: str = ":memory:",
                 confirm_ttl_seconds: float = CONFIRM_TTL_SECONDS) -> None:
        self._memory = memory
        self._conn = connect(db_path)
        self._lock = threading.Lock()
        self._ttl = float(confirm_ttl_seconds)
        with self._lock:
            migrate(self._conn, [
                (1, [
                    "CREATE TABLE IF NOT EXISTS pinned_candidates ("
                    " id INTEGER PRIMARY KEY AUTOINCREMENT,"
                    " channel_id TEXT NOT NULL,"
                    " subject_id TEXT NOT NULL,"
                    " proposer_id TEXT NOT NULL,"
                    " category TEXT NOT NULL,"
                    " text TEXT NOT NULL,"
                    " kind TEXT NOT NULL,"  # pin | unpin
                    " target_fact_id INTEGER,"
                    " reasons TEXT NOT NULL,"
                    " status TEXT NOT NULL,"  # pending|confirmed|rejected|expired
                    " created_at REAL NOT NULL,"
                    " expires_at REAL NOT NULL)",
                    "CREATE TABLE IF NOT EXISTS pinned_audit ("
                    " id INTEGER PRIMARY KEY AUTOINCREMENT,"
                    " at REAL NOT NULL, actor_id TEXT NOT NULL,"
                    " action TEXT NOT NULL, channel_id TEXT NOT NULL,"
                    " subject_id TEXT NOT NULL, category TEXT,"
                    " fact_id INTEGER, candidate_id INTEGER,"
                    " text_hash TEXT, reason TEXT NOT NULL)",
                ]),
            ], namespace="edge.pinned_registration")

    # -- 監査 ----------------------------------------------------------
    def _audit(self, at, actor, action, channel, subject, category,
               fact_id, candidate_id, text, reason):
        self._conn.execute(
            "INSERT INTO pinned_audit (at, actor_id, action, channel_id,"
            " subject_id, category, fact_id, candidate_id, text_hash,"
            " reason) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (float(at), actor, action, channel, subject, category,
             fact_id, candidate_id,
             _hash(text) if text else None, reason))
        self._conn.commit()

    def audit_trail(self) -> tuple[dict, ...]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT at, actor_id, action, channel_id, subject_id,"
                " category, fact_id, candidate_id, text_hash, reason"
                " FROM pinned_audit ORDER BY id").fetchall()
        keys = ("at", "actor_id", "action", "channel_id", "subject_id",
                "category", "fact_id", "candidate_id", "text_hash",
                "reason")
        return tuple(dict(zip(keys, r)) for r in rows)

    # -- 提案・判定 ----------------------------------------------------
    def propose(self, channel_id: str, proposer_id: str, subject_id: str,
                text: str, now: float,
                expires_at: float | None = None) -> dict:
        """発言1件を判定し、自動登録／確認待ち／棄却の結果を返す。"""
        role = ("self" if proposer_id == subject_id else "third_party")
        result = classify(text, actor_role=role)
        return self._apply(channel_id, proposer_id, subject_id, text,
                           result, now, expires_at)

    def propose_system(self, channel_id: str, subject_id: str,
                       category: str, text: str, now: float,
                       expires_at: float) -> dict:
        """予約システム等の構造化イベント。期限なしは登録拒否で閉じる。"""
        if category not in PINNED_FACT_CATEGORIES:
            raise ValueError(f"unknown pinned fact category: {category!r}")
        if expires_at is None or expires_at <= now:
            raise ValueError("system pinned fact needs a future expires_at")
        fact_id = self._memory.pin_fact(channel_id, subject_id, category,
                                        text, now, expires_at=expires_at)
        with self._lock:
            self._audit(now, SYSTEM, "auto_register", channel_id,
                        subject_id, category, fact_id, None, text,
                        "structured_system_event")
        return {"decision": "auto", "category": category,
                "fact_id": fact_id, "candidate_id": None,
                "reasons": ("structured_system_event",)}

    def register_explicit(self, channel_id: str, subject_id: str,
                          category: str, text: str, now: float,
                          actor_id: str = OPERATOR,
                          expires_at: float | None = None) -> dict:
        """運用者の明示登録。分類を運用者が確定済みのため判定器を介さない。"""
        if actor_id != OPERATOR:
            raise PermissionError("explicit registration is operator-only")
        fact_id = self._memory.pin_fact(channel_id, subject_id, category,
                                        text, now, expires_at=expires_at)
        with self._lock:
            self._audit(now, actor_id, "explicit_register", channel_id,
                        subject_id, category, fact_id, None, text,
                        "operator_explicit")
        return {"decision": "auto", "category": category,
                "fact_id": fact_id, "candidate_id": None,
                "reasons": ("operator_explicit",)}

    def _apply(self, channel_id, proposer_id, subject_id, text, result,
               now, expires_at) -> dict:
        if result.decision == "reject":
            with self._lock:
                self._audit(now, proposer_id, "rejected", channel_id,
                            subject_id, result.category, None, None, text,
                            ",".join(result.reasons))
            return {"decision": "reject", "category": result.category,
                    "fact_id": None, "candidate_id": None,
                    "reasons": result.reasons}
        if result.decision == "auto" and proposer_id == subject_id:
            fact_id = self._memory.pin_fact(
                channel_id, subject_id, result.category, text, now,
                expires_at=expires_at)
            with self._lock:
                self._audit(now, proposer_id, "auto_register", channel_id,
                            subject_id, result.category, fact_id, None,
                            text, ",".join(result.reasons))
            return {"decision": "auto", "category": result.category,
                    "fact_id": fact_id, "candidate_id": None,
                    "reasons": result.reasons}
        # confirm: 否定発言は既存事実への解除候補として積む。
        # 第三者申告は判定器が auto を返してもここで確認待ちへ
        # 倒す。確定は本人の定型回答だけであり、第三者だけでは
        # 構造的に確定しない（判定器の変更にも依存しない）。
        reasons = result.reasons
        if result.decision == "auto":
            reasons = reasons + ("third_party_needs_subject_confirmation",)
        kind = "pin"
        target = None
        if "route:unpin_or_correct" in result.reasons:
            kind = "unpin"
            for rec in self._memory.pinned_fact_records(channel_id):
                if rec["author_id"] == subject_id and \
                        rec["category"] == result.category:
                    target = rec["id"]
                    break
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO pinned_candidates (channel_id, subject_id,"
                " proposer_id, category, text, kind, target_fact_id,"
                " reasons, status, created_at, expires_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)",
                (channel_id, subject_id, proposer_id, result.category,
                 text.strip(), kind, target, ",".join(reasons),
                 float(now), float(now) + self._ttl))
            candidate_id = int(cur.lastrowid)
            self._conn.commit()
            self._audit(now, proposer_id, "confirm_requested", channel_id,
                        subject_id, result.category, target, candidate_id,
                        text, ",".join(reasons))
        return {"decision": "confirm", "category": result.category,
                "fact_id": None, "candidate_id": candidate_id,
                "reasons": reasons,
                "confirmation_prompt": self._prompt(result.category,
                                                    text.strip(), kind)}

    @staticmethod
    def _prompt(category: str, text: str, kind: str) -> str:
        """確認質問の定型文。正本は shared.wire の配線契約テンプレート。

        ゲートウェイはこの定型に一致する文面だけへ機械署名するため、
        文面生成をEdge側で独自に変えない。
        """
        return confirmation_prompt(category, text, kind)

    def candidate(self, candidate_id: int) -> dict:
        """候補1件の公開参照（配送レーンが宛先・期限を引くため）。"""
        with self._lock:
            return self._candidate(candidate_id)

    def confirmation_prompt_for(self, candidate_id: int) -> str:
        """候補の確認質問文をその都度機械生成する（台帳へ複写しない）。"""
        cand = self.candidate(candidate_id)
        return self._prompt(cand["category"], cand["text"], cand["kind"])

    # -- 確認・棄却 ----------------------------------------------------
    def _candidate(self, candidate_id: int) -> dict:
        row = self._conn.execute(
            "SELECT id, channel_id, subject_id, proposer_id, category,"
            " text, kind, target_fact_id, status, expires_at"
            " FROM pinned_candidates WHERE id = ?",
            (int(candidate_id),)).fetchone()
        if row is None:
            raise ValueError(f"unknown candidate: {candidate_id}")
        keys = ("id", "channel_id", "subject_id", "proposer_id",
                "category", "text", "kind", "target_fact_id", "status",
                "expires_at")
        return dict(zip(keys, row))

    def pending_candidates(self, channel_id: str,
                           now: float) -> tuple[dict, ...]:
        self._expire(now)
        with self._lock:
            rows = self._conn.execute(
                "SELECT id FROM pinned_candidates WHERE channel_id = ?"
                " AND status = 'pending' ORDER BY id",
                (channel_id,)).fetchall()
            return tuple(self._candidate(int(r[0])) for r in rows)

    def pending_candidates_for_subject(
            self, subject_id: str, now: float) -> tuple[dict, ...]:
        """本人の確認待ち候補（古い順）。確認質問への回答照合用。

        提示先が本人DMの場合、回答は申告チャンネル以外から来るため
        チャンネルではなく主体で引く。
        """
        self._expire(now)
        with self._lock:
            rows = self._conn.execute(
                "SELECT id FROM pinned_candidates WHERE subject_id = ?"
                " AND status = 'pending' ORDER BY id",
                (str(subject_id),)).fetchall()
            return tuple(self._candidate(int(r[0])) for r in rows)

    def _expire(self, now: float) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE pinned_candidates SET status = 'expired'"
                " WHERE status = 'pending' AND expires_at <= ?",
                (float(now),))
            self._conn.commit()

    def confirm(self, candidate_id: int, actor_id: str, now: float,
                expires_at: float | None = None) -> dict:
        """確認待ち候補を確定する。本人か運用者だけが確定できる。"""
        self._expire(now)
        with self._lock:
            cand = self._candidate(candidate_id)
        if cand["status"] != "pending":
            raise ValueError(f"candidate not pending: {cand['status']}")
        if actor_id not in (cand["subject_id"], OPERATOR):
            raise PermissionError(
                "only the subject or operator can confirm")
        if cand["kind"] == "unpin":
            removed = (self._memory.unpin_fact(cand["target_fact_id"])
                       if cand["target_fact_id"] is not None else False)
            fact_id = cand["target_fact_id"]
            action = "unpin_confirmed" if removed else "unpin_no_target"
        else:
            fact_id = self._memory.pin_fact(
                cand["channel_id"], cand["subject_id"], cand["category"],
                cand["text"], now, expires_at=expires_at)
            action = "confirm_register"
        with self._lock:
            self._conn.execute(
                "UPDATE pinned_candidates SET status = 'confirmed'"
                " WHERE id = ?", (int(candidate_id),))
            self._conn.commit()
            self._audit(now, actor_id, action, cand["channel_id"],
                        cand["subject_id"], cand["category"], fact_id,
                        int(candidate_id), cand["text"], "confirmed")
        return {"decision": "confirmed", "category": cand["category"],
                "fact_id": fact_id, "candidate_id": int(candidate_id)}

    def reject_candidate(self, candidate_id: int, actor_id: str,
                         now: float) -> None:
        with self._lock:
            cand = self._candidate(candidate_id)
            if cand["status"] != "pending":
                raise ValueError(f"candidate not pending: {cand['status']}")
            if actor_id not in (cand["subject_id"], OPERATOR):
                raise PermissionError(
                    "only the subject or operator can reject")
            self._conn.execute(
                "UPDATE pinned_candidates SET status = 'rejected'"
                " WHERE id = ?", (int(candidate_id),))
            self._conn.commit()
            self._audit(now, actor_id, "candidate_rejected",
                        cand["channel_id"], cand["subject_id"],
                        cand["category"], None, int(candidate_id),
                        cand["text"], "rejected_by_subject_or_operator")

    # -- 解除・訂正 ----------------------------------------------------
    def _record(self, channel_id: str, fact_id: int) -> dict:
        for rec in self._memory.pinned_fact_records(channel_id):
            if rec["id"] == int(fact_id):
                return rec
        raise ValueError(f"unknown pinned fact: {fact_id}")

    def unpin(self, channel_id: str, fact_id: int, actor_id: str,
              now: float, reason: str) -> bool:
        """誤登録の解除。本人か運用者だけ。第三者は構造的に弾く。"""
        rec = self._record(channel_id, fact_id)
        if actor_id not in (rec["author_id"], OPERATOR):
            raise PermissionError(
                "only the subject or operator can unpin")
        removed = self._memory.unpin_fact(fact_id)
        with self._lock:
            self._audit(now, actor_id, "unpin", channel_id,
                        rec["author_id"], rec["category"], int(fact_id),
                        None, rec["text"], reason)
        return removed

    def correct(self, channel_id: str, fact_id: int, new_text: str,
                actor_id: str, now: float, reason: str,
                expires_at: float | None = None) -> int:
        """訂正: 新規登録が成功してから旧事実を解除する（空白を作らない）。"""
        rec = self._record(channel_id, fact_id)
        if actor_id not in (rec["author_id"], OPERATOR):
            raise PermissionError(
                "only the subject or operator can correct")
        new_id = self._memory.pin_fact(
            channel_id, rec["author_id"], rec["category"], new_text, now,
            expires_at=expires_at)
        if new_id != int(fact_id):
            self._memory.unpin_fact(fact_id)
        with self._lock:
            self._audit(now, actor_id, "correct", channel_id,
                        rec["author_id"], rec["category"], new_id, None,
                        new_text, reason)
        return new_id

    def delete_subject(self, subject_id: str, now: float) -> int:
        """削除請求: 候補本文と監査の主体参照を消す（memory側は別途）。"""
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM pinned_candidates WHERE subject_id = ?"
                " OR proposer_id = ?", (subject_id, subject_id))
            deleted = cur.rowcount
            self._conn.execute(
                "UPDATE pinned_audit SET subject_id = 'deleted',"
                " actor_id = CASE WHEN actor_id = ? THEN 'deleted'"
                " ELSE actor_id END WHERE subject_id = ?"
                " OR actor_id = ?", (subject_id, subject_id, subject_id))
            self._conn.commit()
            self._audit(now, SYSTEM, "delete_subject", "", "deleted",
                        None, None, None, None, "deletion_request")
        return deleted

    def close(self) -> None:
        with self._lock:
            self._conn.close()
