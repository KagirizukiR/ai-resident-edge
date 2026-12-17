"""edge.candidate: 機械的候補抽出、重複排除、優先度付け。

責務: 正規化済みイベント辞書を受け取り、候補にするかどうかを
規則だけで判定する。LLMは呼ばない。送信も記憶参照もしない。
所有state: 既処理イベントIDの集合。
公開API: extract(event) / mark_processed(event_id) / processed_count()
"""
from __future__ import annotations

import threading
import time

from shared.storage import connect, migrate

from .contracts import Candidate


class CandidateExtractor:
    def __init__(self, target_channels: set[str], self_author_id: str = "",
                 max_text_chars: int = 2000,
                 db_path: str | None = None) -> None:
        self._target_channels = set(target_channels)
        self._self_author_id = self_author_id
        self._max_text_chars = max_text_chars
        self._processed: set[str] = set()
        self._lock = threading.Lock()
        # db_path指定時は既処理IDをSQLiteへ保持し、再起動後も重複を防ぐ。
        self._conn = connect(db_path) if db_path else None
        if self._conn is not None:
            with self._lock:
                migrate(self._conn, [(1, [
                    "CREATE TABLE IF NOT EXISTS processed_events ("
                    " event_id TEXT PRIMARY KEY, processed_at REAL NOT NULL)",
                ])], namespace="edge.candidate")
                self._processed = {row[0] for row in self._conn.execute(
                    "SELECT event_id FROM processed_events")}

    def extract(self, event: dict) -> list[Candidate]:
        """イベント辞書から候補を抽出する。対象外は空リスト。

        必須キー: event_id, channel_id, author_id, text, created_at
        任意キー: is_bot, mentions_self, reply_to_self, reply_to, kind
        """
        event_id = str(event.get("event_id", ""))
        channel_id = str(event.get("channel_id", ""))
        author_id = str(event.get("author_id", ""))
        text = str(event.get("text", "")).strip()
        if not event_id or not channel_id or not author_id or not text:
            return []
        if channel_id not in self._target_channels:
            return []
        if author_id == self._self_author_id:
            return []
        if event.get("is_bot"):
            return []
        with self._lock:
            if event_id in self._processed:
                return []

        mentions = bool(event.get("mentions_self"))
        reply_self = bool(event.get("reply_to_self"))
        kind = str(event.get("kind") or
                   ("mention" if mentions else
                    "reply" if reply_self else "message"))
        # 優先度: メンション > 自分への返信 > 通常。長文は僅かに下げる。
        priority = 100 if mentions else 80 if reply_self else 10
        if len(text) > self._max_text_chars:
            text = text[: self._max_text_chars]
            priority -= 5
        return [Candidate(
            event_id=event_id,
            channel_id=channel_id,
            author_id=author_id,
            kind=kind,
            text=text,
            created_at=float(event.get("created_at", 0.0)),
            priority=priority,
            reply_to=event.get("reply_to"),
        )]

    def mark_processed(self, event_id: str,
                       at: float | None = None) -> None:
        with self._lock:
            self._processed.add(str(event_id))
            if self._conn is not None:
                self._conn.execute(
                    "INSERT OR IGNORE INTO processed_events"
                    "(event_id, processed_at) VALUES (?, ?)",
                    (str(event_id), float(time.time() if at is None else at)))
                self._conn.commit()

    def close(self) -> None:
        with self._lock:
            if self._conn is not None:
                self._conn.close()
                self._conn = None

    def processed_count(self) -> int:
        with self._lock:
            return len(self._processed)
