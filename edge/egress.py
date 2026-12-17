"""edge.egress: Discordへの唯一の送信経路。

責務: 署名付き指示だけを受け取り、冪等キーで二重投稿を防ぎ、
失敗時はbackoff記録とdead letterで後続を止めない。
実送信は注入された sender 関数（MVPではモック）に委ねる。
署名なし・冪等キーなしの指示は送信できない。
所有state: outbox（配送台帳・冪等キー・dead letter）。
db_path指定時はSQLiteへ永続化し、再起動後も二重投稿防止と
dead letter・未配送outboxが残る。
公開API: deliver(instruction, now) -> Ack / status(idempotency_key)
         / dead_letters() / pending_outbox() / retry_pending(now)
status の Ack.delivered_at は outbox の配送成立時刻であり、配送
直後落下の活動計上照合（edge.activity_state）が前後判定に使う。
"""
from __future__ import annotations

import json
import threading
from dataclasses import asdict
from typing import Callable

from typing import Iterable

from shared.signing import normalize_public_keys
from shared.storage import connect, migrate

from .contracts import Ack, Instruction, verify_signature

# 失敗時は例外を投げる。戻り値は配送先のメッセージID（返せない
# 送信先は None / 空文字でよい。その場合その提示への返信照合は
# できず、確認回答は安全側に倒れる）。
Sender = Callable[[Instruction], "str | None"]

_MIGRATIONS = [(1, [
    "CREATE TABLE IF NOT EXISTS outbox ("
    " idempotency_key TEXT PRIMARY KEY,"
    " instruction_json TEXT NOT NULL,"
    " status TEXT NOT NULL,"
    " detail TEXT NOT NULL DEFAULT '',"
    " attempts INTEGER NOT NULL DEFAULT 0,"
    " next_attempt_at REAL NOT NULL DEFAULT 0,"
    " updated_at REAL NOT NULL DEFAULT 0)",
]), (2, [
    # 配送先メッセージID。確認質問への返信（reply_to）を候補へ
    # 一意に照合するために保持する（本文ではない）。
    "ALTER TABLE outbox ADD COLUMN message_id TEXT NOT NULL DEFAULT ''",
])]


class Egress:
    def __init__(self, verify_public_key: bytes | str
                 | Iterable[bytes | str],
                 sender: Sender | None = None,
                 max_attempts: int = 3, db_path: str | None = None,
                 backoff_base_seconds: float = 30.0) -> None:
        # Edgeが持つのは検証用公開鍵だけである。秘密鍵は受け取らない。
        # 不正な公開鍵は起動時に弾く（設定ミスの早期検知）。
        self._public_keys = normalize_public_keys(verify_public_key)
        self._sent: list[Instruction] = []
        self._sender: Sender = sender or self._mock_send
        self._max_attempts = max_attempts
        self._backoff_base = backoff_base_seconds
        self._ledger: dict[str, Ack] = {}
        self._dead: list[Instruction] = []
        self._pending: dict[str, Instruction] = {}
        self._next_attempt_at: dict[str, float] = {}
        self._lock = threading.Lock()
        self._conn = connect(db_path) if db_path else None
        if self._conn is not None:
            with self._lock:
                migrate(self._conn, _MIGRATIONS, namespace="edge.egress")
                self._load_locked()

    # --- 永続化 -------------------------------------------------------
    def _load_locked(self) -> None:
        assert self._conn is not None
        for row in self._conn.execute(
                "SELECT instruction_json, status, detail, attempts,"
                " next_attempt_at, message_id, updated_at FROM outbox"):
            instruction = Instruction(**json.loads(row[0]))
            ack = Ack(row[1] == "delivered", instruction.idempotency_key,
                      row[1], row[2], int(row[3]),
                      message_id=str(row[5] or ""),
                      delivered_at=float(row[6] or 0.0)
                      if row[1] == "delivered" else 0.0)
            self._ledger[instruction.idempotency_key] = ack
            if row[1] == "dead_letter":
                self._dead.append(instruction)
            elif row[1] in ("pending", "retry"):
                self._pending[instruction.idempotency_key] = instruction
                self._next_attempt_at[instruction.idempotency_key] = \
                    float(row[4])

    def _persist_locked(self, instruction: Instruction, ack: Ack,
                        now: float) -> None:
        if ack.status == "dead_letter":
            if instruction not in self._dead:
                self._dead.append(instruction)
            self._pending.pop(instruction.idempotency_key, None)
        elif ack.status in ("pending", "retry"):
            self._pending[instruction.idempotency_key] = instruction
        else:
            self._pending.pop(instruction.idempotency_key, None)
        self._ledger[instruction.idempotency_key] = ack
        next_at = now + self._backoff_base * (2 ** max(0, ack.attempts - 1)) \
            if ack.status == "retry" else now
        if ack.status in ("pending", "retry"):
            self._next_attempt_at[instruction.idempotency_key] = next_at
        else:
            self._next_attempt_at.pop(instruction.idempotency_key, None)
        if self._conn is None:
            return
        self._conn.execute(
            "INSERT INTO outbox(idempotency_key, instruction_json, status,"
            " detail, attempts, next_attempt_at, updated_at, message_id)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
            " ON CONFLICT(idempotency_key) DO UPDATE SET"
            " instruction_json=excluded.instruction_json,"
            " status=excluded.status, detail=excluded.detail,"
            " attempts=excluded.attempts,"
            " next_attempt_at=excluded.next_attempt_at,"
            " updated_at=excluded.updated_at,"
            # 既に採番されたメッセージIDは空で上書きしない。
            " message_id=CASE WHEN excluded.message_id != ''"
            " THEN excluded.message_id ELSE outbox.message_id END",
            (instruction.idempotency_key,
             json.dumps(asdict(instruction), ensure_ascii=False),
             ack.status, ack.detail, ack.attempts, next_at, now,
             ack.message_id))
        self._conn.commit()

    def _mock_send(self, instruction: Instruction) -> str:
        self._sent.append(instruction)
        return f"mock-{len(self._sent)}"

    @property
    def sent(self) -> list[Instruction]:
        """モック送信の記録（テスト・確認用）。"""
        with self._lock:
            return list(self._sent)

    # --- 配送 ---------------------------------------------------------
    def deliver(self, instruction: Instruction, now: float) -> Ack:
        with self._lock:
            return self._deliver_locked(instruction, now)

    def _deliver_locked(self, instruction: Instruction, now: float) -> Ack:
        if not instruction.idempotency_key:
            return Ack(False, "", "rejected", "missing_idempotency_key")
        prior = self._ledger.get(instruction.idempotency_key)
        if prior is not None and prior.status == "delivered":
            return Ack(True, instruction.idempotency_key, "duplicate",
                       "already_delivered", prior.attempts,
                       message_id=prior.message_id,
                       delivered_at=prior.delivered_at)
        if prior is not None and prior.status == "dead_letter":
            return Ack(False, instruction.idempotency_key, "dead_letter",
                       prior.detail, prior.attempts,
                       message_id=prior.message_id)
        if not verify_signature(instruction, self._public_keys):
            ack = Ack(False, instruction.idempotency_key, "rejected",
                      "bad_signature")
            self._persist_locked(instruction, ack, now)
            return ack
        if now > instruction.expires_at:
            ack = Ack(False, instruction.idempotency_key, "rejected",
                      "expired")
            self._persist_locked(instruction, ack, now)
            return ack
        if instruction.action == "silence":
            ack = Ack(True, instruction.idempotency_key, "delivered",
                      "silence_no_post", delivered_at=now)
            self._persist_locked(instruction, ack, now)
            return ack

        # 送信前にoutboxへpendingを残す。送信直後に落ちても、
        # 再起動後に未配送として拾い直せる（冪等キーで二重投稿は防ぐ）。
        self._persist_locked(
            instruction,
            Ack(False, instruction.idempotency_key, "pending", "", 0), now)
        attempts = 0
        last_error = ""
        while attempts < self._max_attempts:
            attempts += 1
            try:
                message_id = self._sender(instruction)
                ack = Ack(True, instruction.idempotency_key,
                          "delivered", "", attempts,
                          message_id=str(message_id or ""),
                          delivered_at=now)
                self._persist_locked(instruction, ack, now)
                return ack
            except Exception as exc:  # 配送失敗は台帳へ記録して続ける
                last_error = type(exc).__name__
        ack = Ack(False, instruction.idempotency_key, "dead_letter",
                  last_error, attempts)
        self._persist_locked(instruction, ack, now)
        return ack

    def pending_outbox(self) -> list[Instruction]:
        """未配送のまま残っている指示。再起動後の再送対象。"""
        with self._lock:
            return list(self._pending.values())

    def retry_pending(self, now: float) -> list[Ack]:
        """期限が来たpendingだけを再送する。期限前には触らない。

        指示自体の期限切れはrejectedとして閉じる。
        """
        with self._lock:
            pending = [instruction for key, instruction
                       in self._pending.items()
                       if self._next_attempt_at.get(key, 0.0) <= now]
            results = []
            for instruction in pending:
                # pending台帳を外してから通常経路で判定し直す。
                self._ledger.pop(instruction.idempotency_key, None)
                self._pending.pop(instruction.idempotency_key, None)
                self._next_attempt_at.pop(instruction.idempotency_key, None)
                results.append(self._deliver_locked(instruction, now))
            return results

    def status(self, idempotency_key: str) -> Ack | None:
        with self._lock:
            return self._ledger.get(idempotency_key)

    def dead_letters(self) -> list[Instruction]:
        with self._lock:
            return list(self._dead)

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
