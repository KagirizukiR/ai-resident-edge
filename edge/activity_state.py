"""edge.activity_state: 活動時刻・連続投稿数の再起動跨ぎ永続化。

責務: チャンネルごとの最終活動時刻（人間の発言／自分の配送）と
連続投稿数をSQLiteへ保存し、再起動後に復元する。時刻と数値だけを
持ち、本文・発言者・生成文の字段はスキーマに存在しない。
所有state: edge_activity_state テーブル（このモジュールだけが
書き換える）。adapterの写しとguardの連続数は、起動時にここから
同じ値で復元され、以後はadapter経由の更新だけがここへ書く
（単一の書き手で写しの分岐を防ぐ）。
公開API: load() / save(channel_id, last_activity_at,
         consecutive_posts, updated_at) / snapshot()

破損・欠落の扱い: 読めない行・型や範囲が壊れた行は初期値
（活動なし・連続0）へ倒し、理由コードだけを呼び出し側へ返す
（破損した実値はログへ出さない。本文が紛れ込んでいても漏らさ
ないため）。行が無いチャンネルも初期値であり、欠落自体は
adapterが起動ログへ明示する。

Core側の休息補完との二重回復防止（契約）: Edge復元値は
hours_since_activity（前回活動から今回候補までの空白）として
Coreへ1回だけ供給される。Coreは復元直後の最初の判断でだけ、
その値と「Core保存時刻から判断時刻までの経過」の大きい方を
1回だけ消費する（core.freewill、レーンC第237波）。つまり同じ
空白は合計されず、開始が早い方（大きい方）が勝つ。Edgeは
prepare時点で新しい活動時刻を先に永続化してからCoreへ渡すため、
Core消費後にEdgeが落ちても同じ空白を再供給しない。保存に失敗
したらCoreへ渡さず閉じる（adapter側の契約）。
"""
from __future__ import annotations

import math
import threading
from dataclasses import dataclass

from shared.storage import connect, migrate


@dataclass(frozen=True)
class ActivityState:
    """1チャンネル分の活動状態。時刻と数値のみ。"""

    last_activity_at: float
    consecutive_posts: int


def _valid_time(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    if not math.isfinite(number) or number <= 0.0:
        return None
    return number


def _parse_row(row) -> tuple[str, ActivityState] | tuple[None, str]:
    channel_id = row["channel_id"]
    if not isinstance(channel_id, str) or not channel_id:
        return None, "channel_id_invalid"
    last_activity_at = _valid_time(row["last_activity_at"])
    if last_activity_at is None:
        return None, "last_activity_at_invalid"
    consecutive = row["consecutive_posts"]
    if isinstance(consecutive, bool) \
            or not isinstance(consecutive, int) or consecutive < 0:
        return None, "consecutive_posts_invalid"
    if _valid_time(row["updated_at"]) is None:
        return None, "updated_at_invalid"
    return channel_id, ActivityState(
        last_activity_at=last_activity_at,
        consecutive_posts=consecutive)


class ActivityStateStore:
    def __init__(self, db_path: str = ":memory:") -> None:
        self._conn = connect(db_path)
        self._lock = threading.Lock()
        with self._lock:
            migrate(self._conn, [(1, [
                # チャンネルごとの最終活動時刻と連続投稿数だけ。
                # 本文・発言者の字段は存在しない。CHECKで範囲外を
                # 構造的に入れられなくし、型の破損はload側で弾く。
                "CREATE TABLE IF NOT EXISTS edge_activity_state ("
                " channel_id TEXT PRIMARY KEY,"
                " last_activity_at REAL NOT NULL"
                " CHECK (last_activity_at > 0),"
                " consecutive_posts INTEGER NOT NULL DEFAULT 0"
                " CHECK (consecutive_posts >= 0),"
                " updated_at REAL NOT NULL CHECK (updated_at > 0))",
            ])], namespace="edge.activity_state")

    def load(self) -> tuple[dict[str, ActivityState], list[str]]:
        """全チャンネル分を復元する。

        戻り値: (正常行の写し, 破損行の理由コード列)。
        DB自体が読めない場合は例外を上げ、呼び出し側が初期値＋
        ログ明示へ倒す。
        """
        with self._lock:
            rows = self._conn.execute(
                "SELECT channel_id, last_activity_at,"
                " consecutive_posts, updated_at"
                " FROM edge_activity_state").fetchall()
        states: dict[str, ActivityState] = {}
        corrupt: list[str] = []
        for row in rows:
            channel_id, parsed = _parse_row(row)
            if channel_id is None:
                corrupt.append(str(parsed))
                continue
            states[channel_id] = parsed
        return states, corrupt

    def save(self, channel_id: str, last_activity_at: float,
             consecutive_posts: int, updated_at: float) -> None:
        """1チャンネル分を上書き保存する。失敗は例外で可視化する。"""
        if not isinstance(channel_id, str) or not channel_id:
            raise ValueError("activity state needs a channel_id")
        last = _valid_time(last_activity_at)
        updated = _valid_time(updated_at)
        if last is None or updated is None:
            raise ValueError("activity state times must be positive")
        if isinstance(consecutive_posts, bool) \
                or not isinstance(consecutive_posts, int) \
                or consecutive_posts < 0:
            raise ValueError("consecutive_posts must be >= 0")
        with self._lock:
            self._conn.execute(
                "INSERT INTO edge_activity_state"
                " (channel_id, last_activity_at, consecutive_posts,"
                "  updated_at) VALUES (?, ?, ?, ?)"
                " ON CONFLICT(channel_id) DO UPDATE SET"
                "  last_activity_at = excluded.last_activity_at,"
                "  consecutive_posts = excluded.consecutive_posts,"
                "  updated_at = excluded.updated_at",
                (channel_id, last, consecutive_posts, updated))
            self._conn.commit()

    def snapshot(self) -> dict[str, dict]:
        """観測用の写し（時刻と数値のみ）。破損行は含めない。"""
        states, _corrupt = self.load()
        return {
            channel_id: {
                "last_activity_at": state.last_activity_at,
                "consecutive_posts": state.consecutive_posts,
            }
            for channel_id, state in sorted(states.items())
        }
