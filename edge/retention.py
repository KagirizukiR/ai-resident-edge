"""edge.retention: 保持期間ポリシーと定期削除、削除請求の受付台帳。

責務: 保持期間の判定と削除の実行手順だけを持つ。記憶・同意の
実データは各モジュールが所有し、ここは公開API経由で削除を依頼する
（他モジュール内部へ直接アクセスしない。依存は注入された
オブジェクトの公開APIだけ）。
所有state: 削除請求台帳（このモジュールだけが書き換える）。

ポリシー（契約条件草案・同意案内と一致）:
- 会話・記憶・文字起こし結果: 180日で削除
- 同意記録: 契約期間中＋終了後90日まで保持し、その後削除
- メンバー削除請求: 受付から14日以内目標（本実装は即時実行し、
  台帳に受付・完了・期限を残して遅延を検出できるようにする）
- バックアップ: 30日以内のローテーションで消去
  （古いバックアップファイルを削除し、削除済みデータが
  バックアップ内に残り続けないようにする）

メンバー削除請求では会話・記憶を消し、同意は撤回して以後の
記録対象から外す。同意記録自体は同意の証明として契約期間中＋
終了後90日まで保持し、保持期間切れの定期削除で消す。
文字起こし記録（transcripts）が注入された場合は、削除請求と
保持期間切れ（会話・記憶と同じ180日）の両方で対象分を消し、
消し残し確認にも含める。同意撤回そのものによる過去文字起こし
削除は、撤回を受ける側（runner等）が同じ delete_user を呼ぶ。
記憶内の音声分はkind列（text / voice_transcript、旧行は不明）で
特定し、音声同意撤回では delete_user_kind で音声分だけを消す
（text分・不明分は不変）。削除請求と180日sweepはkindを問わず
不明分も含めて消し、sweep件数はkind別内訳も報告する。
"""
from __future__ import annotations

import os
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from shared.storage import connect, migrate

DAY = 86400.0
VOICE_CONSENT_SCOPE = "voice_transcription"


class MemoryLike(Protocol):
    def purge_expired(self, now: float, retention_seconds: float,
                      kind: str | None = None) -> int: ...
    def delete_user(self, author_id: str) -> int: ...
    def delete_user_kind(self, author_id: str, kind: str) -> int: ...
    def count_user(self, author_id: str) -> int: ...
    def count_user_kind(self, author_id: str, kind: str) -> int: ...


class TranscriptsLike(Protocol):
    def purge_expired(self, now: float, retention_seconds: float) -> int: ...
    def delete_user(self, author_id: str) -> int: ...
    def count_user(self, author_id: str) -> int: ...


class ConsentLike(Protocol):
    def purge_expired(self, now: float,
                      contract_ended_at: float | None,
                      grace_seconds: float) -> int: ...
    def is_consented(self, user_id: str, scope: str) -> bool: ...
    def revoke(self, user_id: str, scope: str, at: float) -> None: ...


@dataclass(frozen=True)
class RetentionPolicy:
    memory_retention_seconds: float = 180 * DAY
    consent_grace_seconds: float = 90 * DAY
    deletion_request_target_seconds: float = 14 * DAY
    backup_max_age_seconds: float = 30 * DAY


@dataclass(frozen=True)
class SweepReport:
    memory_deleted: int = 0
    # kind別内訳（text / voice_transcript / unknown=旧行NULL）。
    memory_deleted_by_kind: tuple[tuple[str, int], ...] = ()
    transcripts_deleted: int = 0
    consent_deleted: int = 0
    backups_deleted: int = 0
    deletion_requests_completed: int = 0


@dataclass(frozen=True)
class DeletionRequest:
    user_id: str
    requested_at: float
    due_at: float
    status: str  # "pending" | "completed"
    completed_at: float | None = None
    deleted_count: int = 0


class RetentionSweeper:
    """定期削除と削除請求処理の実行役。タイマーは持たず、呼び出し側が回す。"""

    def __init__(self, memory: MemoryLike, consent: ConsentLike, *,
                 policy: RetentionPolicy | None = None,
                 db_path: str = ":memory:",
                 consent_scopes: tuple[str, ...] = (VOICE_CONSENT_SCOPE,),
                 transcripts: TranscriptsLike | None = None,
                 ) -> None:
        self._memory = memory
        self._consent = consent
        self._transcripts = transcripts
        self._policy = policy or RetentionPolicy()
        self._scopes = consent_scopes
        self._lock = threading.Lock()
        self._conn = connect(db_path)
        with self._lock:
            migrate(self._conn, [(1, [
                "CREATE TABLE IF NOT EXISTS deletion_requests ("
                " user_id TEXT NOT NULL,"
                " requested_at REAL NOT NULL,"
                " due_at REAL NOT NULL,"
                " status TEXT NOT NULL DEFAULT 'pending',"
                " completed_at REAL,"
                " deleted_count INTEGER NOT NULL DEFAULT 0,"
                " PRIMARY KEY (user_id, requested_at))",
            ])], namespace="edge.retention")

    # --- 削除請求 -----------------------------------------------------
    def request_deletion(self, user_id: str, now: float) -> DeletionRequest:
        """削除請求を受け付け、期限（受付＋14日）を台帳へ残す。"""
        due = float(now) + self._policy.deletion_request_target_seconds
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO deletion_requests"
                "(user_id, requested_at, due_at) VALUES (?, ?, ?)",
                (user_id, float(now), due))
            self._conn.commit()
        return DeletionRequest(user_id, float(now), due, "pending")

    def process_deletion_requests(self, now: float) -> list[DeletionRequest]:
        """未処理の削除請求を即時実行する。

        記憶と文字起こし記録を消し、同意を撤回して以後の記録対象
        から外す。削除後に残件が0であることを確認してから完了に
        する。消し残しがあれば例外にして完了扱いにしない。
        deleted_count は記憶＋文字起こしの合計。
        """
        with self._lock:
            rows = self._conn.execute(
                "SELECT user_id, requested_at, due_at FROM deletion_requests"
                " WHERE status = 'pending' ORDER BY requested_at").fetchall()
        completed: list[DeletionRequest] = []
        for user_id, requested_at, due_at in rows:
            deleted = self._memory.delete_user(user_id)
            if self._transcripts is not None:
                deleted += self._transcripts.delete_user(user_id)
            for scope in self._scopes:
                if self._consent.is_consented(user_id, scope):
                    self._consent.revoke(user_id, scope, float(now))
            remaining = self._memory.count_user(user_id)
            if self._transcripts is not None:
                remaining += self._transcripts.count_user(user_id)
            if remaining:
                raise RuntimeError(
                    f"deletion incomplete for {user_id}: {remaining} rows")
            with self._lock:
                self._conn.execute(
                    "UPDATE deletion_requests SET status = 'completed',"
                    " completed_at = ?, deleted_count = ?"
                    " WHERE user_id = ? AND requested_at = ?",
                    (float(now), deleted, user_id, float(requested_at)))
                self._conn.commit()
            completed.append(DeletionRequest(
                user_id, float(requested_at), float(due_at), "completed",
                float(now), deleted))
        return completed

    def deletion_requests(self) -> list[DeletionRequest]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT user_id, requested_at, due_at, status,"
                " completed_at, deleted_count FROM deletion_requests"
                " ORDER BY requested_at").fetchall()
        return [DeletionRequest(r[0], float(r[1]), float(r[2]), r[3],
                                None if r[4] is None else float(r[4]),
                                int(r[5])) for r in rows]

    def overdue_deletion_requests(self, now: float) -> list[DeletionRequest]:
        """期限（14日）を過ぎても未完了の請求。観測・警告用。"""
        return [r for r in self.deletion_requests()
                if r.status == "pending" and float(now) > r.due_at]

    # --- 定期削除 -----------------------------------------------------
    def rotate_backups(self, backup_dir: str, now: float) -> int:
        """30日を超えたバックアップファイルを削除し、件数を返す。

        バックアップ内の削除済みデータは、このローテーションで
        30日以内に消える。対象はディレクトリ直下の通常ファイルだけ。
        """
        directory = Path(backup_dir)
        if not directory.is_dir():
            return 0
        cutoff = float(now) - self._policy.backup_max_age_seconds
        deleted = 0
        for path in sorted(directory.iterdir()):
            if path.is_file() and path.stat().st_mtime < cutoff:
                os.unlink(path)
                deleted += 1
        return deleted

    def run_sweep(self, now: float, *,
                  contract_ended_at: float | None = None,
                  backup_dir: str | None = None) -> SweepReport:
        """定期削除を1回実行する。呼び出し側が日次等で回す想定。"""
        completed = self.process_deletion_requests(now)
        # kind別に同じ180日境界で消し、内訳を残す（unknownは旧行NULL）。
        by_kind = tuple(
            (kind, self._memory.purge_expired(
                now, self._policy.memory_retention_seconds, kind=kind))
            for kind in ("text", "voice_transcript", "unknown"))
        memory_deleted = sum(count for _, count in by_kind)
        transcripts_deleted = (
            self._transcripts.purge_expired(
                now, self._policy.memory_retention_seconds)
            if self._transcripts is not None else 0)
        consent_deleted = self._consent.purge_expired(
            now, contract_ended_at, self._policy.consent_grace_seconds)
        backups_deleted = (self.rotate_backups(backup_dir, now)
                           if backup_dir else 0)
        return SweepReport(
            memory_deleted=memory_deleted,
            memory_deleted_by_kind=by_kind,
            transcripts_deleted=transcripts_deleted,
            consent_deleted=consent_deleted,
            backups_deleted=backups_deleted,
            deletion_requests_completed=len(completed))

    def close(self) -> None:
        with self._lock:
            self._conn.close()
