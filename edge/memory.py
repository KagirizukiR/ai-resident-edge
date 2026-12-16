"""edge.memory: SQL記憶と鮮度階層抽出。記憶の正本はここだけにある。

責務: イベントと結果をSQLiteへ記録し、候補に対して鮮度階層
(immediate / today / recent_7d / archive) の予算内で最小文脈を返す。
所有state: 記憶テーブル（このモジュールだけが書き換える）。
公開API: record(...) / context_for(candidate, now) / delete_user(user_id)
         / purge_expired(now, retention_seconds) / count_user(user_id)
"""
from __future__ import annotations

import threading

from shared.storage import connect, migrate

from .contracts import Candidate, ContextItem, ContextPacket

# 階層予算（文字数）。直前・当日を強く、古い記憶は弱く。
DEFAULT_TIER_BUDGETS = {
    "immediate": 8 * 240,
    "today": 12 * 180,
    "recent_7d": 8 * 160,
    "archive": 8 * 160,
}
_DAY = 86400.0


def _tier_of(created_at: float, now: float) -> str:
    age = now - created_at
    if age <= 3600:
        return "immediate"
    if age <= _DAY:
        return "today"
    if age <= 7 * _DAY:
        return "recent_7d"
    return "archive"


class MemoryStore:
    def __init__(self, db_path: str = ":memory:",
                 tier_budgets: dict[str, int] | None = None) -> None:
        self._conn = connect(db_path)
        self._lock = threading.Lock()
        self._budgets = dict(tier_budgets or DEFAULT_TIER_BUDGETS)
        with self._lock:
            migrate(self._conn, [
                (1, [
                    "CREATE TABLE IF NOT EXISTS memory ("
                    " id INTEGER PRIMARY KEY AUTOINCREMENT,"
                    " channel_id TEXT NOT NULL,"
                    " author_id TEXT NOT NULL,"
                    " text TEXT NOT NULL,"
                    " created_at REAL NOT NULL)",
                    "CREATE INDEX IF NOT EXISTS idx_memory_channel_time"
                    " ON memory(channel_id, created_at DESC)",
                ]),
                (2, [
                    "CREATE INDEX IF NOT EXISTS idx_memory_author"
                    " ON memory(author_id)",
                ]),
            ], namespace="edge.memory")

    def record(self, channel_id: str, author_id: str, text: str,
               created_at: float) -> None:
        if not text:
            return
        with self._lock:
            self._conn.execute(
                "INSERT INTO memory(channel_id, author_id, text, created_at)"
                " VALUES (?, ?, ?, ?)",
                (channel_id, author_id, text, float(created_at)))
            self._conn.commit()

    def context_for(self, candidate: Candidate, now: float) -> ContextPacket:
        """候補チャンネルの文脈を鮮度階層の予算内で新しい順に返す。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT author_id, text, created_at FROM memory"
                " WHERE channel_id = ? ORDER BY created_at DESC LIMIT 500",
                (candidate.channel_id,)).fetchall()
        used = {tier: 0 for tier in self._budgets}
        items: list[ContextItem] = []
        for author_id, text, created_at in rows:
            tier = _tier_of(float(created_at), now)
            budget = self._budgets.get(tier, 0)
            if used[tier] + len(text) > budget:
                continue
            used[tier] += len(text)
            items.append(ContextItem(tier=tier, author_id=author_id,
                                     text=text,
                                     created_at=float(created_at)))
        items.reverse()  # 古い順に戻して会話の流れを保つ
        return ContextPacket(items=tuple(items),
                             total_chars=sum(used.values()))

    def delete_user(self, author_id: str) -> int:
        """削除要求に応じ、対象ユーザーの記憶を消して件数を返す。"""
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM memory WHERE author_id = ?", (author_id,))
            self._conn.commit()
            return cur.rowcount

    def purge_expired(self, now: float,
                      retention_seconds: float = 180 * _DAY) -> int:
        """保持期間を過ぎた記憶を削除し、件数を返す。

        境界ちょうど（now - created_at == retention）は保持し、
        それより古いものだけを消す。secure_delete有効化済みのため、
        削除行の本文は空きページにも残らない。
        """
        cutoff = float(now) - float(retention_seconds)
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM memory WHERE created_at < ?", (cutoff,))
            self._conn.commit()
            return cur.rowcount

    def count_user(self, author_id: str) -> int:
        with self._lock:
            return int(self._conn.execute(
                "SELECT COUNT(*) FROM memory WHERE author_id = ?",
                (author_id,)).fetchone()[0])

    def count(self) -> int:
        with self._lock:
            return int(self._conn.execute(
                "SELECT COUNT(*) FROM memory").fetchone()[0])

    def close(self) -> None:
        with self._lock:
            self._conn.close()
