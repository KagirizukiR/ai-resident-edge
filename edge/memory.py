"""edge.memory: SQL記憶と鮮度階層抽出。記憶の正本はここだけにある。

責務: イベントと結果をSQLiteへ記録し、候補に対して鮮度階層
(immediate / today / recent_7d / archive) の予算内で最小文脈を返す。
あわせて固定事実（pinned facts: 安全・禁止・約束・確定予約）を
鮮度階層とは独立したテーブルで保持し、古さ・階層予算・保持期間
パージによらず文脈へ常時全件入れる。固定事実の解除は明示的な
unpin_fact か delete_user（本人の削除請求）だけであり、古い順の
自動追い出しは構造的に持たない。
所有state: 記憶テーブルと固定事実テーブル（このモジュールだけが書き換える）。
公開API: record(...) / context_for(candidate, now) / delete_user(user_id)
         / delete_user_kind(user_id, kind) / count_user_kind(user_id, kind)
         / purge_expired(now, retention_seconds) / count_user(user_id)
         / pin_fact(...) / unpin_fact(fact_id) / pinned_facts_for(channel_id)

kind列（移行v5）: 新規行は "text"（テキスト発言・自発言）か
"voice_transcript"（音声文字起こし本文）のどちらかを必ず持つ。
音声同意撤回では delete_user_kind(author, "voice_transcript") で
音声分だけを消し、text分は不変に保つ。kind列追加前に書かれた
旧行は kind=NULL（不明）であり、音声分と特定できないため撤回では
消さない（誤ってtext分まで消さない側に倒す）。旧行は本人の削除
請求（delete_user、全kind＋不明分）と保持期間180日sweep
（purge_expired、全kind＋不明分）でのみ消える。
"""
from __future__ import annotations

import threading

from shared.storage import connect, migrate
from shared.wire import (PINNED_FACT_CATEGORIES,
                         PinnedRegistrationBudgetExceededError)

from .contracts import Candidate, ContextItem, ContextPacket

# 階層予算（文字数）。直前・当日を強く、古い記憶は弱く。
DEFAULT_TIER_BUDGETS = {
    "immediate": 8 * 240,
    "today": 12 * 180,
    "recent_7d": 8 * 160,
    "archive": 8 * 160,
}
_DAY = 86400.0

# 記憶行の由来。書き込み時に必ずどちらかを指定する（既定はtext）。
# 旧行のNULL（不明）は書き込みでは作れない。
MEMORY_KIND_TEXT = "text"
MEMORY_KIND_VOICE_TRANSCRIPT = "voice_transcript"
MEMORY_KINDS = (MEMORY_KIND_TEXT, MEMORY_KIND_VOICE_TRANSCRIPT)
# kind列追加前の旧行（kind=NULL）の呼び名。書き込みkindとしては不可で、
# purge_expired の絞り込み指定でのみ使う。
MEMORY_KIND_UNKNOWN = "unknown"

# 固定事実の上限。圧縮プロファイルの返信文脈予算2,000トークン
# （約3,000文字）の内側で、候補本文と当日文脈の余地を残す値。
# 上限超過は最古の自動追い出しではなく登録拒否で閉じ、運用側が
# 統合・解除してから登録し直す。
DEFAULT_PINNED_CHAR_BUDGET = 1_800
DEFAULT_PINNED_MAX_FACTS = 32
MAX_PINNED_FACT_CHARS = 500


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
                 tier_budgets: dict[str, int] | None = None,
                 pinned_char_budget: int = DEFAULT_PINNED_CHAR_BUDGET,
                 pinned_max_facts: int = DEFAULT_PINNED_MAX_FACTS) -> None:
        self._conn = connect(db_path)
        self._lock = threading.Lock()
        self._budgets = dict(tier_budgets or DEFAULT_TIER_BUDGETS)
        self._pinned_char_budget = int(pinned_char_budget)
        self._pinned_max_facts = int(pinned_max_facts)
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
                (3, [
                    "CREATE TABLE IF NOT EXISTS pinned_facts ("
                    " id INTEGER PRIMARY KEY AUTOINCREMENT,"
                    " channel_id TEXT NOT NULL,"
                    " author_id TEXT NOT NULL,"
                    " category TEXT NOT NULL,"
                    " text TEXT NOT NULL,"
                    " created_at REAL NOT NULL,"
                    " UNIQUE(channel_id, author_id, category, text))",
                    "CREATE INDEX IF NOT EXISTS idx_pinned_channel"
                    " ON pinned_facts(channel_id, id)",
                ]),
                (4, [
                    # promise / reservation の有効期限。期限切れは文脈へ
                    # 入れない（古い約束・過ぎた予約が常時有効化する事故
                    # の防止）。safety / prohibition は原則期限なし(NULL)。
                    "ALTER TABLE pinned_facts ADD COLUMN expires_at REAL",
                ]),
                (5, [
                    # 由来kind。旧行はNULL（不明）のまま残し、後方互換を
                    # 保つ。NULL行は音声同意撤回では消えず、削除請求と
                    # 保持期間sweepでのみ消える（モジュール冒頭参照）。
                    "ALTER TABLE memory ADD COLUMN kind TEXT",
                    "CREATE INDEX IF NOT EXISTS idx_memory_author_kind"
                    " ON memory(author_id, kind)",
                ]),
            ], namespace="edge.memory")

    def record(self, channel_id: str, author_id: str, text: str,
               created_at: float,
               kind: str = MEMORY_KIND_TEXT) -> None:
        if kind not in MEMORY_KINDS:
            raise ValueError(f"unknown memory kind: {kind!r}")
        if not text:
            return
        with self._lock:
            self._conn.execute(
                "INSERT INTO memory"
                "(channel_id, author_id, text, created_at, kind)"
                " VALUES (?, ?, ?, ?, ?)",
                (channel_id, author_id, text, float(created_at), kind))
            self._conn.commit()

    # -- 固定事実 ------------------------------------------------------
    def pin_fact(self, channel_id: str, author_id: str, category: str,
                 text: str, created_at: float,
                 expires_at: float | None = None) -> int:
        """安全・禁止・約束・確定予約を固定事実として登録しidを返す。

        同一内容の再登録は既存idを返す（冪等）。分類不正・本文空・
        上限超過は登録拒否（ValueError）で閉じ、既存の固定事実を
        追い出して空けることはしない。
        """
        if category not in PINNED_FACT_CATEGORIES:
            raise ValueError(f"unknown pinned fact category: {category!r}")
        text = text.strip()
        if not channel_id or not author_id or not text:
            raise ValueError("pinned fact needs channel, author and text")
        if len(text) > MAX_PINNED_FACT_CHARS:
            raise ValueError(
                f"pinned fact exceeds {MAX_PINNED_FACT_CHARS} chars")
        with self._lock:
            existing = self._conn.execute(
                "SELECT id FROM pinned_facts WHERE channel_id = ?"
                " AND author_id = ? AND category = ? AND text = ?",
                (channel_id, author_id, category, text)).fetchone()
            if existing is not None:
                return int(existing[0])
            count, chars = self._conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(LENGTH(text)), 0)"
                " FROM pinned_facts WHERE channel_id = ?",
                (channel_id,)).fetchone()
            if count + 1 > self._pinned_max_facts:
                raise PinnedRegistrationBudgetExceededError(
                    "pinned fact count budget exceeded for channel; "
                    "consolidate or unpin before adding",
                    count=count + 1, limit=self._pinned_max_facts,
                    resource="pinned_fact_count")
            if chars + len(text) > self._pinned_char_budget:
                raise PinnedRegistrationBudgetExceededError(
                    "pinned fact char budget exceeded for channel; "
                    "consolidate or unpin before adding",
                    count=chars + len(text),
                    limit=self._pinned_char_budget,
                    resource="pinned_fact_chars")
            cur = self._conn.execute(
                "INSERT INTO pinned_facts"
                " (channel_id, author_id, category, text, created_at,"
                "  expires_at) VALUES (?, ?, ?, ?, ?, ?)",
                (channel_id, author_id, category, text, float(created_at),
                 None if expires_at is None else float(expires_at)))
            self._conn.commit()
            return int(cur.lastrowid)

    def unpin_fact(self, fact_id: int) -> bool:
        """固定事実を明示的に解除する。解除したときだけTrue。"""
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM pinned_facts WHERE id = ?", (int(fact_id),))
            self._conn.commit()
            return cur.rowcount > 0

    def pinned_fact_records(self, channel_id: str) -> tuple[dict, ...]:
        """固定事実の台帳行（id・主体・分類・期限）を登録順に返す。

        登録フロー（edge.pinned_registration）の権限判定・解除・訂正が
        使う公開API。本文の所有はこのモジュールのまま。
        """
        with self._lock:
            rows = self._conn.execute(
                "SELECT id, author_id, category, text, created_at,"
                " expires_at FROM pinned_facts WHERE channel_id = ?"
                " ORDER BY id", (channel_id,)).fetchall()
        return tuple(
            {"id": int(r[0]), "author_id": r[1], "category": r[2],
             "text": r[3], "created_at": float(r[4]),
             "expires_at": None if r[5] is None else float(r[5])}
            for r in rows)

    def pinned_facts_for(self, channel_id: str,
                         now: float | None = None) -> tuple[ContextItem, ...]:
        """チャンネルの固定事実を登録順に返す（鮮度で絞らない）。

        now を渡した場合は有効期限切れ（expires_at <= now）を除く。
        期限切れ行自体は台帳に残り、明示解除か削除請求で消える。
        """
        with self._lock:
            rows = self._conn.execute(
                "SELECT author_id, category, text, created_at"
                " FROM pinned_facts WHERE channel_id = ?"
                " AND (? IS NULL OR expires_at IS NULL OR expires_at > ?)"
                " ORDER BY id",
                (channel_id, now, now)).fetchall()
        return tuple(
            ContextItem(tier=f"pinned:{category}", author_id=author_id,
                        text=text, created_at=float(created_at))
            for author_id, category, text, created_at in rows)

    def context_for(self, candidate: Candidate, now: float) -> ContextPacket:
        """候補チャンネルの文脈を返す。

        固定事実は鮮度・階層予算・直近500件制限の外で常時全件を
        先頭へ入れ、その後に鮮度階層の予算内で選んだ項目を古い順に
        並べる。
        """
        pinned = self.pinned_facts_for(candidate.channel_id, now=now)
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
        pinned_chars = sum(len(item.text) for item in pinned)
        return ContextPacket(
            items=pinned + tuple(items),
            total_chars=pinned_chars + sum(used.values()),
            pinned_chars=pinned_chars)

    def delete_user_kind(self, author_id: str, kind: str) -> int:
        """対象ユーザーの指定kindの記憶だけを消し、件数を返す。

        音声同意撤回用: kind="voice_transcript" で音声分だけを消し、
        text分とkind不明（NULL）の旧行は不変に保つ。固定事実は
        対象外（削除請求でのみ消える）。
        """
        if kind not in MEMORY_KINDS:
            raise ValueError(f"unknown memory kind: {kind!r}")
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM memory WHERE author_id = ? AND kind = ?",
                (author_id, kind))
            self._conn.commit()
            return cur.rowcount

    def count_user_kind(self, author_id: str, kind: str) -> int:
        if kind not in MEMORY_KINDS:
            raise ValueError(f"unknown memory kind: {kind!r}")
        with self._lock:
            return int(self._conn.execute(
                "SELECT COUNT(*) FROM memory"
                " WHERE author_id = ? AND kind = ?",
                (author_id, kind)).fetchone()[0])

    def delete_user(self, author_id: str) -> int:
        """削除要求に応じ、対象ユーザーの記憶と固定事実を消す。

        本人の削除請求は固定事実の保持より優先する。kindを問わず
        text・voice_transcript・kind不明（NULL）の旧行すべてが対象。
        返り値は記憶＋固定事実の削除件数合計。
        """
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM memory WHERE author_id = ?", (author_id,))
            deleted = cur.rowcount
            cur = self._conn.execute(
                "DELETE FROM pinned_facts WHERE author_id = ?", (author_id,))
            deleted += cur.rowcount
            self._conn.commit()
            return deleted

    def purge_expired(self, now: float,
                      retention_seconds: float = 180 * _DAY,
                      kind: str | None = None) -> int:
        """保持期間を過ぎた記憶を削除し、件数を返す。

        境界ちょうど（now - created_at == retention）は保持し、
        それより古いものだけを消す。kind=None（既定）ではkindを
        問わずtext・voice_transcript・kind不明（NULL）の旧行
        すべてが同じ180日境界で対象になる。kindを指定すると
        そのkindだけ（"unknown" はNULL旧行だけ）を同じ境界で
        消す。secure_delete有効化済みのため、削除行の本文は
        空きページにも残らない。固定事実は保持期間パージの
        対象外であり、明示解除か削除請求でのみ消える。
        """
        if kind is not None and kind not in MEMORY_KINDS + (
                MEMORY_KIND_UNKNOWN,):
            raise ValueError(f"unknown memory kind: {kind!r}")
        cutoff = float(now) - float(retention_seconds)
        with self._lock:
            if kind is None:
                cur = self._conn.execute(
                    "DELETE FROM memory WHERE created_at < ?", (cutoff,))
            elif kind == MEMORY_KIND_UNKNOWN:
                cur = self._conn.execute(
                    "DELETE FROM memory WHERE created_at < ?"
                    " AND kind IS NULL", (cutoff,))
            else:
                cur = self._conn.execute(
                    "DELETE FROM memory WHERE created_at < ? AND kind = ?",
                    (cutoff, kind))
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
