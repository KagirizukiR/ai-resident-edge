"""edge.activity_state: 活動状態・頻度上限投稿時刻・配送計上の永続化。

責務: チャンネルごとの最終活動時刻（人間の発言／自分の配送）と
連続投稿数、頻度上限（max_posts_per_hour）の投稿時刻列をSQLiteへ
保存し、再起動後に復元する。時刻・数値・冪等キーだけを持ち、
本文・発言者・生成文の字段はスキーマに存在しない。冪等キーは
egress outboxにもある配送識別子であり、同じ配送を二重に数えない
ための照合キーとしてだけ使う。
所有state: edge_activity_state / edge_post_times /
edge_delivery_count_marks テーブル（このモジュールだけが書き換える）。
adapterの写しとguardの連続数・投稿時刻列は、起動時にここから同じ
値で復元され、以後はadapter（定期生成はnotes）経由の更新だけが
ここへ書く（単一の書き手で写しの分岐を防ぐ）。
公開API: load() / save(...) / snapshot()
         / append_post_time(...) / load_post_times()
         / prune_post_times(...) / post_times_snapshot()
         / begin_delivery_count(...) / complete_delivery_count(...)
         / complete_periodic_delivery_count(...)
         / pending_delivery_counts() / reconcile_delivery_count(...)
         / discard_delivery_count(...)

配送直後落下窓の照合（契約）: 配送前に計上マーク（pending）を
残し、配送成立後の活動保存と同一トランザクションで counted へ
進める。配送直後・保存前に落ちた場合は pending マークと egress
outbox の delivered 記録が残るため、起動時（およびegress再送後）
に adapter が両者を照合し、連続数・活動時刻・投稿時刻を1回だけ
前進させる。counted 済みは二度数えない。outbox に配送記録が
無い／拒否・dead letter の pending は未配送として機械的に捨てる。
人間の発言による連続リセットが配送より後に保存済みの場合は、
連続数は戻さず投稿時刻だけを数える（superseded）。

破損・欠落の扱い: 読めない行・型や範囲が壊れた行は初期値へ倒し、
理由コードだけを呼び出し側へ返す（破損した実値はログへ出さない。
本文が紛れ込んでいても漏らさないため）。投稿時刻・計上マークの
破損行は機械的に削除して再発を防ぐ。窓（1時間）より古い投稿
時刻は append / prune で機械的に落とす。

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
import uuid
from dataclasses import dataclass

from shared.storage import connect, migrate

# 頻度上限の窓。guard の判定（now - t >= 3600 で窓外）と同値。
POST_TIME_WINDOW_SECONDS = 3600.0

_SAVE_KINDS = ("activity", "human", "delivery", "reconcile")
_MARK_SCOPES = ("adapter", "periodic")


@dataclass(frozen=True)
class ActivityState:
    """1チャンネル分の活動状態。時刻と数値のみ。"""

    last_activity_at: float
    consecutive_posts: int


@dataclass(frozen=True)
class DeliveryCountMark:
    """配送計上の照合マーク。識別子・チャンネル・時刻のみ。"""

    idempotency_key: str
    channel_id: str
    scope: str  # "adapter" | "periodic"
    posted_at: float
    activity_at: float
    created_at: float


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
            ]), (2, [
                # 最終保存の種別（human/delivery/reconcile）。配送
                # 直後落下の照合で、人間のリセットが配送より後に
                # 保存済みかを機械判定するために持つ。時刻・種別のみ。
                "ALTER TABLE edge_activity_state"
                " ADD COLUMN updated_kind TEXT NOT NULL DEFAULT ''",
                # 頻度上限の投稿時刻列。チャンネル・時刻と、同じ
                # 配送を二重に数えないための冪等キーだけを持つ。
                "CREATE TABLE IF NOT EXISTS edge_post_times ("
                " delivery_key TEXT PRIMARY KEY,"
                " channel_id TEXT NOT NULL,"
                " posted_at REAL NOT NULL CHECK (posted_at > 0))",
                "CREATE INDEX IF NOT EXISTS idx_edge_post_times_channel"
                " ON edge_post_times(channel_id, posted_at)",
                # 配送計上マーク。配送前にpendingを残し、活動保存と
                # 同一トランザクションでcountedへ進める。識別子・
                # チャンネル・時刻のみで本文は持たない。
                "CREATE TABLE IF NOT EXISTS edge_delivery_count_marks ("
                " idempotency_key TEXT PRIMARY KEY,"
                " channel_id TEXT NOT NULL,"
                " scope TEXT NOT NULL"
                " CHECK (scope IN ('adapter', 'periodic')),"
                " posted_at REAL NOT NULL CHECK (posted_at > 0),"
                " activity_at REAL NOT NULL CHECK (activity_at > 0),"
                " counted INTEGER NOT NULL DEFAULT 0"
                " CHECK (counted IN (0, 1)),"
                " created_at REAL NOT NULL CHECK (created_at > 0),"
                " counted_at REAL NOT NULL DEFAULT 0)",
                "CREATE INDEX IF NOT EXISTS"
                " idx_edge_delivery_count_marks_pending"
                " ON edge_delivery_count_marks(counted, posted_at)",
            ])], namespace="edge.activity_state")

    # -- 活動状態 -----------------------------------------------------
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

    def _upsert_activity_locked(self, channel_id: str,
                                last_activity_at: float,
                                consecutive_posts: int,
                                updated_at: float, kind: str) -> None:
        self._conn.execute(
            "INSERT INTO edge_activity_state"
            " (channel_id, last_activity_at, consecutive_posts,"
            "  updated_at, updated_kind) VALUES (?, ?, ?, ?, ?)"
            " ON CONFLICT(channel_id) DO UPDATE SET"
            "  last_activity_at = excluded.last_activity_at,"
            "  consecutive_posts = excluded.consecutive_posts,"
            "  updated_at = excluded.updated_at,"
            "  updated_kind = excluded.updated_kind",
            (channel_id, last_activity_at, consecutive_posts,
             updated_at, kind))

    @staticmethod
    def _validate_activity(channel_id: object,
                           last_activity_at: object,
                           consecutive_posts: object,
                           updated_at: object) -> tuple[float, float]:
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
        return last, updated

    def save(self, channel_id: str, last_activity_at: float,
             consecutive_posts: int, updated_at: float,
             kind: str = "activity") -> None:
        """1チャンネル分を上書き保存する。失敗は例外で可視化する。"""
        last, updated = self._validate_activity(
            channel_id, last_activity_at, consecutive_posts, updated_at)
        if kind not in _SAVE_KINDS:
            raise ValueError("unknown activity save kind")
        with self._lock:
            self._upsert_activity_locked(
                channel_id, last, consecutive_posts, updated, kind)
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

    # -- 頻度上限の投稿時刻列 -----------------------------------------
    def _insert_post_time_locked(self, channel_id: str,
                                 posted_at: float,
                                 delivery_key: str) -> bool:
        cursor = self._conn.execute(
            "INSERT OR IGNORE INTO edge_post_times"
            " (delivery_key, channel_id, posted_at) VALUES (?, ?, ?)",
            (delivery_key, channel_id, posted_at))
        return cursor.rowcount > 0

    def append_post_time(self, channel_id: str, posted_at: float,
                         delivery_key: str | None = None) -> bool:
        """投稿時刻を1件追加する。同じ冪等キーは二重に入れない。

        追加と同時に、同じチャンネルの窓外（1時間以上前）の時刻を
        機械的に落とす。戻り値は実際に追加されたか。
        """
        if not isinstance(channel_id, str) or not channel_id:
            raise ValueError("post time needs a channel_id")
        posted = _valid_time(posted_at)
        if posted is None:
            raise ValueError("post time must be positive")
        key = delivery_key if isinstance(delivery_key, str) \
            and delivery_key else f"unkeyed:{uuid.uuid4().hex}"
        with self._lock:
            inserted = self._insert_post_time_locked(
                channel_id, posted, key)
            self._conn.execute(
                "DELETE FROM edge_post_times"
                " WHERE channel_id = ? AND posted_at <= ?",
                (channel_id, posted - POST_TIME_WINDOW_SECONDS))
            self._conn.commit()
        return inserted

    def load_post_times(
            self) -> tuple[dict[str, list[tuple[str, float]]], list[str]]:
        """投稿時刻列を復元する（チャンネルごとに時刻昇順）。

        破損行は理由コードだけを返して機械的に削除し、初期値
        （その時刻は数えない）へ倒す。窓外判定は呼び出し側の
        判定時刻で行うため、ここでは時刻の新旧で落とさない
        （合成時刻系でも壁時計で誤って消さない）。
        """
        with self._lock:
            rows = self._conn.execute(
                "SELECT delivery_key, channel_id, posted_at"
                " FROM edge_post_times ORDER BY posted_at").fetchall()
            times: dict[str, list[tuple[str, float]]] = {}
            corrupt: list[str] = []
            for row in rows:
                key, channel_id = row["delivery_key"], row["channel_id"]
                posted = _valid_time(row["posted_at"])
                reason = None
                if not isinstance(key, str) or not key:
                    reason = "delivery_key_invalid"
                elif not isinstance(channel_id, str) or not channel_id:
                    reason = "channel_id_invalid"
                elif posted is None:
                    reason = "posted_at_invalid"
                if reason is not None:
                    corrupt.append(reason)
                    self._conn.execute(
                        "DELETE FROM edge_post_times"
                        " WHERE delivery_key IS ?", (key,))
                    continue
                times.setdefault(channel_id, []).append((key, posted))
            if corrupt:
                self._conn.commit()
        return times, corrupt

    def prune_post_times(self, channel_id: str, cutoff: float) -> int:
        """cutoff以前（窓外）の投稿時刻を落とす。削除件数を返す。"""
        with self._lock:
            cursor = self._conn.execute(
                "DELETE FROM edge_post_times"
                " WHERE channel_id = ? AND posted_at <= ?",
                (channel_id, float(cutoff)))
            self._conn.commit()
        return cursor.rowcount

    def post_times_snapshot(self) -> dict[str, list[float]]:
        times, _corrupt = self.load_post_times()
        return {channel_id: [posted for _key, posted in entries]
                for channel_id, entries in sorted(times.items())}

    # -- 配送計上マーク（配送直後落下窓の照合） -----------------------
    def begin_delivery_count(self, idempotency_key: str,
                             channel_id: str, scope: str,
                             posted_at: float, activity_at: float,
                             created_at: float) -> str:
        """配送前にpendingマークを残す。

        戻り値: "pending"（新規／未計上）または "counted"（計上済み。
        同じ配送の再試行であり、二重に数えてはならない）。
        同じキーでチャンネル・scopeが食い違う場合は例外で閉じる。
        """
        if not isinstance(idempotency_key, str) or not idempotency_key:
            raise ValueError("delivery count needs an idempotency_key")
        if not isinstance(channel_id, str) or not channel_id:
            raise ValueError("delivery count needs a channel_id")
        if scope not in _MARK_SCOPES:
            raise ValueError("unknown delivery count scope")
        posted = _valid_time(posted_at)
        activity = _valid_time(activity_at)
        created = _valid_time(created_at)
        if posted is None or activity is None or created is None:
            raise ValueError("delivery count times must be positive")
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO edge_delivery_count_marks"
                " (idempotency_key, channel_id, scope, posted_at,"
                "  activity_at, counted, created_at, counted_at)"
                " VALUES (?, ?, ?, ?, ?, 0, ?, 0)",
                (idempotency_key, channel_id, scope, posted,
                 activity, created))
            row = self._conn.execute(
                "SELECT channel_id, scope, counted"
                " FROM edge_delivery_count_marks"
                " WHERE idempotency_key = ?",
                (idempotency_key,)).fetchone()
            self._conn.commit()
        if row is None or row["channel_id"] != channel_id \
                or row["scope"] != scope:
            raise ValueError("delivery count key collision")
        return "counted" if row["counted"] else "pending"

    def discard_delivery_count(self, idempotency_key: str) -> bool:
        """未配送が確定したpendingマークを捨てる。countedは消さない。"""
        with self._lock:
            cursor = self._conn.execute(
                "DELETE FROM edge_delivery_count_marks"
                " WHERE idempotency_key = ? AND counted = 0",
                (idempotency_key,))
            self._conn.commit()
        return cursor.rowcount > 0

    def pending_delivery_counts(
            self) -> tuple[list[DeliveryCountMark], list[str]]:
        """未計上マークを投稿時刻順に返す。破損行は削除して理由だけ返す。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT idempotency_key, channel_id, scope, posted_at,"
                " activity_at, created_at"
                " FROM edge_delivery_count_marks WHERE counted = 0"
                " ORDER BY posted_at, created_at").fetchall()
            marks: list[DeliveryCountMark] = []
            corrupt: list[str] = []
            for row in rows:
                key = row["idempotency_key"]
                channel_id = row["channel_id"]
                scope = row["scope"]
                posted = _valid_time(row["posted_at"])
                activity = _valid_time(row["activity_at"])
                created = _valid_time(row["created_at"])
                reason = None
                if not isinstance(key, str) or not key:
                    reason = "idempotency_key_invalid"
                elif not isinstance(channel_id, str) or not channel_id:
                    reason = "channel_id_invalid"
                elif scope not in _MARK_SCOPES:
                    reason = "scope_invalid"
                elif posted is None or activity is None or created is None:
                    reason = "mark_time_invalid"
                if reason is not None:
                    corrupt.append(reason)
                    self._conn.execute(
                        "DELETE FROM edge_delivery_count_marks"
                        " WHERE idempotency_key IS ?", (key,))
                    continue
                marks.append(DeliveryCountMark(
                    idempotency_key=key, channel_id=channel_id,
                    scope=scope, posted_at=posted,
                    activity_at=activity, created_at=created))
            if corrupt:
                self._conn.commit()
        return marks, corrupt

    def _mark_locked(self, idempotency_key: str):
        return self._conn.execute(
            "SELECT idempotency_key, channel_id, scope, posted_at,"
            " activity_at, counted, created_at"
            " FROM edge_delivery_count_marks WHERE idempotency_key = ?",
            (idempotency_key,)).fetchone()

    def complete_delivery_count(self, idempotency_key: str,
                                channel_id: str,
                                last_activity_at: float,
                                consecutive_posts: int,
                                updated_at: float,
                                posted_at: float) -> bool:
        """配送成立後の活動保存と計上完了を同一トランザクションで行う。

        活動状態・投稿時刻・counted化が全部入るか全部入らないか
        であり、途中で落ちてもpendingマークが残って起動時照合で
        1回だけ補正される。計上済みなら何もせず False。
        """
        last, updated = self._validate_activity(
            channel_id, last_activity_at, consecutive_posts, updated_at)
        posted = _valid_time(posted_at)
        if posted is None:
            raise ValueError("post time must be positive")
        with self._lock:
            try:
                mark = self._mark_locked(idempotency_key)
                if mark is None:
                    raise KeyError("delivery count mark missing")
                if mark["counted"]:
                    return False
                if mark["channel_id"] != channel_id \
                        or mark["scope"] != "adapter":
                    raise ValueError("delivery count key collision")
                self._upsert_activity_locked(
                    channel_id, last, consecutive_posts, updated,
                    "delivery")
                self._insert_post_time_locked(
                    channel_id, posted, idempotency_key)
                self._conn.execute(
                    "UPDATE edge_delivery_count_marks"
                    " SET counted = 1, counted_at = ?"
                    " WHERE idempotency_key = ?",
                    (updated, idempotency_key))
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        return True

    def complete_periodic_delivery_count(
            self, idempotency_key: str, channel_id: str,
            posted_at: float, updated_at: float) -> bool:
        """定期生成の配送計上（投稿時刻のみ。活動状態は触らない）。"""
        posted = _valid_time(posted_at)
        updated = _valid_time(updated_at)
        if posted is None or updated is None:
            raise ValueError("delivery count times must be positive")
        with self._lock:
            try:
                mark = self._mark_locked(idempotency_key)
                if mark is None:
                    raise KeyError("delivery count mark missing")
                if mark["counted"]:
                    return False
                if mark["channel_id"] != channel_id \
                        or mark["scope"] != "periodic":
                    raise ValueError("delivery count key collision")
                self._insert_post_time_locked(
                    channel_id, posted, idempotency_key)
                self._conn.execute(
                    "UPDATE edge_delivery_count_marks"
                    " SET counted = 1, counted_at = ?"
                    " WHERE idempotency_key = ?",
                    (updated, idempotency_key))
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        return True

    def reconcile_delivery_count(self, idempotency_key: str,
                                 delivered_at: float,
                                 updated_at: float) -> dict:
        """outboxで配送済みと確認できたpendingマークを1回だけ計上する。

        adapter scope: 連続数を+1し活動時刻を前進させる。ただし
        人間の発言によるリセットが配送より後に保存済みなら連続数は
        戻さず（superseded）、投稿時刻だけを数える。periodic scope:
        投稿時刻だけを数える。計上済みは already_counted で何もしない。
        """
        delivered = _valid_time(delivered_at)
        updated = _valid_time(updated_at)
        if delivered is None or updated is None:
            raise ValueError("reconcile times must be positive")
        with self._lock:
            try:
                mark = self._mark_locked(idempotency_key)
                if mark is None:
                    raise KeyError("delivery count mark missing")
                channel_id = mark["channel_id"]
                posted = float(mark["posted_at"])
                result = {
                    "channel_id": channel_id,
                    "scope": mark["scope"],
                    "posted_at": posted,
                    "last_activity_at": None,
                    "consecutive_posts": None,
                }
                if mark["counted"]:
                    result["outcome"] = "already_counted"
                    return result
                self._insert_post_time_locked(
                    channel_id, posted, idempotency_key)
                if mark["scope"] == "periodic":
                    result["outcome"] = "applied"
                else:
                    row = self._conn.execute(
                        "SELECT channel_id, last_activity_at,"
                        " consecutive_posts, updated_at, updated_kind"
                        " FROM edge_activity_state"
                        " WHERE channel_id = ?",
                        (channel_id,)).fetchone()
                    parsed = _parse_row(row) if row is not None \
                        else (None, "missing")
                    if parsed[0] is not None:
                        state = parsed[1]
                        base_last = state.last_activity_at
                        base_consecutive = state.consecutive_posts
                        row_updated = float(row["updated_at"])
                        row_kind = row["updated_kind"]
                    else:
                        # 欠落・破損行は初期値から補正する。
                        base_last = 0.0
                        base_consecutive = 0
                        row_updated = 0.0
                        row_kind = ""
                    activity_at = float(mark["activity_at"])
                    if row_kind == "human" \
                            and row_updated > delivered \
                            and base_last >= activity_at:
                        result["outcome"] = "superseded"
                        result["last_activity_at"] = base_last
                        result["consecutive_posts"] = base_consecutive
                    else:
                        new_last = max(base_last, activity_at)
                        new_consecutive = base_consecutive + 1
                        self._upsert_activity_locked(
                            channel_id, new_last, new_consecutive,
                            max(updated, row_updated), "reconcile")
                        result["outcome"] = "applied"
                        result["last_activity_at"] = new_last
                        result["consecutive_posts"] = new_consecutive
                self._conn.execute(
                    "UPDATE edge_delivery_count_marks"
                    " SET counted = 1, counted_at = ?"
                    " WHERE idempotency_key = ?",
                    (updated, idempotency_key))
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise
        return result
