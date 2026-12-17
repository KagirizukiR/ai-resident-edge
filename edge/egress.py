"""edge.egress: Discordへの唯一の送信経路。

責務: 署名付き指示だけを受け取り、冪等キーで二重投稿を防ぎ、
失敗時はbackoff記録とdead letterで後続を止めない。senderが
retryable=False（401/403・Retry-After待ちの429等、即時再試行が
有害な失敗）を返した時は試行上限まで叩かず1回でdead letterへ
確定させる。再送はdead letter整理経路を通す。dead letterの
理由はsender例外のreason_code（列挙コード）があればそれを、
無ければ例外型名を残す（自由文・本文は残さない）。
実送信は注入された sender 関数（MVPではモック）に委ねる。
署名なし・冪等キーなしの指示は送信できない。
所有state: outbox（配送台帳・冪等キー・dead letter）。
db_path指定時はSQLiteへ永続化し、再起動後も二重投稿防止と
dead letter・未配送outboxが残る。
公開API: deliver(instruction, now) -> Ack / status(idempotency_key)
         / dead_letters() / pending_outbox() / retry_pending(now)
dead letter整理（第274波）: dead_letter_records()（メタデータのみ）
/ requeue_dead_letter(key, now)（冪等キー維持でpendingへ戻す。
期限切れ指示は署名対象のexpires_atをEdgeで延ばせないため拒否し、
破棄へ回す。再送回数上限と最小間隔あり）/ discard_dead_letter
(key, now)（本文を消去し冪等キーの墓標だけ残す）。整理CLI等の
別プロセスが同じDBを整理した分は、dead_letters / retry_pending
等の観測時点で取り込む（常駐側の滞留件数が古いまま残らない）。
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
]), (3, [
    # dead letter整理（第274波）の再送上限・間隔判定用。
    "ALTER TABLE outbox ADD COLUMN requeue_count"
    " INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE outbox ADD COLUMN last_requeue_at"
    " REAL NOT NULL DEFAULT 0",
])]

# dead letter再送の既定上限・最小間隔。運用者操作でも無制限に
# 再送を繰り返して配送先を叩かないための機械的上限であり、
# 整理経路（integration.dead_letter）が明示して渡す。
DEFAULT_MAX_REQUEUES = 3
DEFAULT_MIN_REQUEUE_INTERVAL_SECONDS = 60.0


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
        # dead letter整理用の写し（DB接続時はDBが正本）。
        self._dead_at: dict[str, float] = {}
        self._requeue_count: dict[str, int] = {}
        self._last_requeue_at: dict[str, float] = {}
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
                "SELECT idempotency_key, instruction_json, status,"
                " detail, attempts, next_attempt_at, message_id,"
                " updated_at, requeue_count, last_requeue_at"
                " FROM outbox"):
            key = str(row[0])
            self._requeue_count[key] = int(row[8] or 0)
            self._last_requeue_at[key] = float(row[9] or 0.0)
            if row[2] == "discarded":
                # 破棄済みは本文を消去済みで墓標だけが残る。
                # 冪等キーは保持し、同じ指示の再投稿を防ぐ。
                self._ledger[key] = Ack(False, key, "discarded",
                                        row[3], int(row[4]))
                continue
            instruction = Instruction(**json.loads(row[1]))
            ack = Ack(row[2] == "delivered", instruction.idempotency_key,
                      row[2], row[3], int(row[4]),
                      message_id=str(row[6] or ""),
                      delivered_at=float(row[7] or 0.0)
                      if row[2] == "delivered" else 0.0)
            self._ledger[instruction.idempotency_key] = ack
            if row[2] == "dead_letter":
                self._dead.append(instruction)
                self._dead_at[key] = float(row[7] or 0.0)
            elif row[2] in ("pending", "retry"):
                self._pending[instruction.idempotency_key] = instruction
                self._next_attempt_at[instruction.idempotency_key] = \
                    float(row[5])

    def _persist_locked(self, instruction: Instruction, ack: Ack,
                        now: float) -> None:
        if ack.status == "dead_letter":
            if instruction not in self._dead:
                self._dead.append(instruction)
            self._dead_at[instruction.idempotency_key] = float(now)
            self._pending.pop(instruction.idempotency_key, None)
        elif ack.status == "discarded":
            self._dead = [i for i in self._dead
                          if i.idempotency_key
                          != instruction.idempotency_key]
            self._dead_at.pop(instruction.idempotency_key, None)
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
        if prior is not None and prior.status == "discarded":
            # 運用者が破棄した指示は、同じ冪等キーでは再投稿しない。
            return Ack(False, instruction.idempotency_key, "discarded",
                       prior.detail, prior.attempts)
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
                last_error = str(
                    getattr(exc, "reason_code", "") or "") \
                    or type(exc).__name__
                if getattr(exc, "retryable", True) is False:
                    # 即時再試行が有害な失敗（認証・権限・
                    # Retry-After待ち等）は上限まで叩かない。
                    break
        ack = Ack(False, instruction.idempotency_key, "dead_letter",
                  last_error, attempts)
        self._persist_locked(instruction, ack, now)
        return ack

    # --- dead letter整理（第274波） ----------------------------------
    def _sync_external_locked(self) -> None:
        """別プロセス（整理CLI）の整理結果をDBから取り込む。

        dead letter→pending（再送）/ discarded（破棄）の遷移だけを
        反映する。配送成立（delivered）は常駐側だけが行うため、
        ここでは触らない。DB未接続時はメモリが正本で何もしない。
        """
        if self._conn is None:
            return
        rows = self._conn.execute(
            "SELECT idempotency_key, instruction_json, status, detail,"
            " attempts, next_attempt_at, updated_at, requeue_count,"
            " last_requeue_at FROM outbox"
            " WHERE status IN ('dead_letter', 'pending', 'retry',"
            " 'discarded')").fetchall()
        dead_keys = {i.idempotency_key for i in self._dead}
        for row in rows:
            key, status = str(row[0]), str(row[2])
            self._requeue_count[key] = int(row[7] or 0)
            self._last_requeue_at[key] = float(row[8] or 0.0)
            if status == "discarded":
                if key in dead_keys or key in self._pending:
                    self._dead = [i for i in self._dead
                                  if i.idempotency_key != key]
                    self._pending.pop(key, None)
                    self._next_attempt_at.pop(key, None)
                    self._dead_at.pop(key, None)
                    self._ledger[key] = Ack(False, key, "discarded",
                                            row[3], int(row[4]))
                continue
            if status in ("pending", "retry"):
                if key in dead_keys:
                    # 外部で再送へ回された。pendingとして拾い直す。
                    instruction = Instruction(**json.loads(row[1]))
                    self._dead = [i for i in self._dead
                                  if i.idempotency_key != key]
                    self._dead_at.pop(key, None)
                    self._pending[key] = instruction
                    self._next_attempt_at[key] = float(row[5] or 0.0)
                    self._ledger[key] = Ack(False, key, status, row[3],
                                            int(row[4]))
                continue
            # dead_letter: 外部で新たに滞留した分（別常駐の失敗等）
            if key not in dead_keys and key not in self._pending:
                prior = self._ledger.get(key)
                if prior is None or prior.status != "delivered":
                    instruction = Instruction(**json.loads(row[1]))
                    self._dead.append(instruction)
                    self._dead_at[key] = float(row[6] or 0.0)
                    self._ledger[key] = Ack(False, key, "dead_letter",
                                            row[3], int(row[4]))

    def dead_letter_records(self, now: float) -> list[dict]:
        """滞留一覧用メタデータ。本文・宛先は含めない。"""
        with self._lock:
            self._sync_external_locked()
            records = []
            for instruction in self._dead:
                key = instruction.idempotency_key
                ack = self._ledger.get(key)
                records.append({
                    "key": key,
                    "at": float(self._dead_at.get(key, 0.0)),
                    "attempts": int(ack.attempts) if ack else 0,
                    "reason_code": str(ack.detail) if ack else "",
                    "requeue_count": int(
                        self._requeue_count.get(key, 0)),
                    "expired": bool(now > instruction.expires_at),
                })
            return sorted(records, key=lambda r: (r["at"], r["key"]))

    def requeue_dead_letter(
            self, idempotency_key: str, now: float, *,
            max_requeues: int = DEFAULT_MAX_REQUEUES,
            min_interval_seconds: float
            = DEFAULT_MIN_REQUEUE_INTERVAL_SECONDS) -> dict:
        """dead letterを同じ冪等キーのままpendingへ戻す。

        実送信は既存の retry_pending（PendingWorker）が行い、
        配送成立済み判定・署名・期限の検査も通常経路を通るため、
        二重投稿は冪等キー台帳で防がれる。期限切れ指示は
        expires_atが署名対象でEdgeでは延ばせないため拒否する
        （古い発言を後から投稿しない。破棄で整理する）。
        戻り値: {"ok": bool, "code": 理由コード}
        """
        with self._lock:
            self._sync_external_locked()
            instruction = next(
                (i for i in self._dead
                 if i.idempotency_key == idempotency_key), None)
            if instruction is None:
                prior = self._ledger.get(idempotency_key)
                return {"ok": False, "code": "not_dead_letter"
                        if prior is not None else "not_found"}
            if now > instruction.expires_at:
                return {"ok": False, "code": "instruction_expired"}
            count = int(self._requeue_count.get(idempotency_key, 0))
            if count >= int(max_requeues):
                return {"ok": False, "code": "requeue_limit"}
            last = float(self._last_requeue_at.get(idempotency_key, 0.0))
            if last > 0 and now - last < float(min_interval_seconds):
                return {"ok": False, "code": "requeue_too_soon"}
            self._requeue_count[idempotency_key] = count + 1
            self._last_requeue_at[idempotency_key] = float(now)
            self._dead = [i for i in self._dead
                          if i.idempotency_key != idempotency_key]
            self._dead_at.pop(idempotency_key, None)
            self._pending[idempotency_key] = instruction
            self._next_attempt_at[idempotency_key] = float(now)
            self._ledger[idempotency_key] = Ack(
                False, idempotency_key, "pending", "", 0)
            if self._conn is not None:
                self._conn.execute(
                    "UPDATE outbox SET status = 'pending', attempts = 0,"
                    " next_attempt_at = ?, updated_at = ?,"
                    " requeue_count = ?, last_requeue_at = ?"
                    " WHERE idempotency_key = ?"
                    " AND status = 'dead_letter'",
                    (float(now), float(now), count + 1, float(now),
                     idempotency_key))
                self._conn.commit()
            return {"ok": True, "code": "requeued"}

    def discard_dead_letter(self, idempotency_key: str,
                            now: float) -> dict:
        """dead letterを破棄する。本文を消去し墓標だけ残す。

        冪等キーの墓標（status=discarded）を保持するため、同じ
        指示が後から再提示されても投稿されない。
        戻り値: {"ok": bool, "code": 理由コード}
        """
        with self._lock:
            self._sync_external_locked()
            instruction = next(
                (i for i in self._dead
                 if i.idempotency_key == idempotency_key), None)
            if instruction is None:
                prior = self._ledger.get(idempotency_key)
                return {"ok": False, "code": "not_dead_letter"
                        if prior is not None else "not_found"}
            prior = self._ledger.get(idempotency_key)
            detail = prior.detail if prior else ""
            attempts = prior.attempts if prior else 0
            self._dead = [i for i in self._dead
                          if i.idempotency_key != idempotency_key]
            self._dead_at.pop(idempotency_key, None)
            self._pending.pop(idempotency_key, None)
            self._next_attempt_at.pop(idempotency_key, None)
            self._ledger[idempotency_key] = Ack(
                False, idempotency_key, "discarded", detail, attempts)
            if self._conn is not None:
                # instruction_json（本文入り）を消去する。
                # secure_delete=ON のため空きページにも残らない。
                self._conn.execute(
                    "UPDATE outbox SET status = 'discarded',"
                    " instruction_json = '{}', updated_at = ?"
                    " WHERE idempotency_key = ?"
                    " AND status = 'dead_letter'",
                    (float(now), idempotency_key))
                self._conn.commit()
            return {"ok": True, "code": "discarded"}

    def pending_outbox(self) -> list[Instruction]:
        """未配送のまま残っている指示。再起動後の再送対象。"""
        with self._lock:
            self._sync_external_locked()
            return list(self._pending.values())

    def retry_pending(self, now: float) -> list[Ack]:
        """期限が来たpendingだけを再送する。期限前には触らない。

        指示自体の期限切れはrejectedとして閉じる。
        """
        with self._lock:
            # 整理CLIが再送へ回したdead letterもここで拾う。
            self._sync_external_locked()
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
            self._sync_external_locked()
            return list(self._dead)

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None
