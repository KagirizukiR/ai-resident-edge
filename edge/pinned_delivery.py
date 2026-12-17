"""edge.pinned_delivery: 固定事実の確認質問の配送レーンと再提示間隔。

責務: 確認待ち候補（edge.pinned_registration 所有）に対する確認質問の
宛先決定・提示回数・次回提示時刻だけを所有する。質問文そのものは
保持せず、配送の都度 registry の公開APIから機械生成させる（健康情報
等の候補本文を台帳へ複写しない）。実送信は注入された deliver_fn の
先（integration.pinned_lane が署名検証・guard・egress を通す）にあり、
本モジュールはネットワークへ出ない。機械経路にLLMは置かない。

宛先契約（プライバシー）:
- 本人申告（proposer == subject）: 申告のあったチャンネルへ提示する。
  本人がその場で述べた内容の確認であり、新規の開示にならない。
- 第三者申告・運用者提案（proposer != subject）: 本人DM
  （dm:<subject_id>）へだけ提示する。第三者が述べた健康情報等を
  公開チャンネルで本人へ突きつけない。

再提示間隔（候補の有効期限7日の内側で最大3回）:
- 1回目: 候補発生直後（即時）
- 2回目: 発生から1日後
- 3回目: 発生から3日後
- 以後は提示しない。候補は7日で失効し、失効後は提示しない。
提示の連打で本人を追い立てず、無回答でも安全事実が登録されない
経路（確認待ちのまま失効）を運用側が候補一覧で拾える形にする。
配送失敗（egress dead letter等）は提示回数に数えず、1時間後に
再試行する。失敗5回で打ち切り status=failed として可視化する。

提示メッセージIDの台帳（pinned_presentations）も所有する。確認待ち
候補が複数あるとき、本人の定型回答は返信先（reply_to）メッセージID
で対象候補を一意に照合する。IDだけを持ち本文は持たない。再提示の
たびに新しい提示IDが同じ候補へ紐付く（古い提示への返信も照合できる）。
"""
from __future__ import annotations

import threading
from typing import Callable

from shared.storage import connect, migrate

DAY = 86400.0
# 候補発生からの提示オフセット秒。長さが最大提示回数になる。
PRESENTATION_OFFSETS = (0.0, 1 * DAY, 3 * DAY)
FAILURE_BACKOFF_SECONDS = 3600.0
MAX_FAILURES = 5

# deliver_fn(row) -> "delivered" | "closed" | その他は失敗として扱う。
# row は candidate_id / lane / destination / subject_id / presentations。
DeliverFn = Callable[[dict], str]

_COLUMNS = ("candidate_id", "lane", "destination", "subject_id",
            "presentations", "failures", "next_due_at", "status",
            "created_at", "expires_at", "last_result")


class ConfirmationDeliveryLane:
    """確認質問の配送台帳。候補本文・質問文は保持しない。"""

    def __init__(self, db_path: str = ":memory:",
                 offsets: tuple[float, ...] = PRESENTATION_OFFSETS,
                 failure_backoff_seconds: float = FAILURE_BACKOFF_SECONDS,
                 max_failures: int = MAX_FAILURES) -> None:
        if not offsets or offsets[0] != 0.0 or \
                tuple(sorted(offsets)) != tuple(offsets):
            raise ValueError("offsets must start at 0 and ascend")
        self._offsets = tuple(float(o) for o in offsets)
        self._backoff = float(failure_backoff_seconds)
        self._max_failures = int(max_failures)
        self._conn = connect(db_path)
        self._lock = threading.Lock()
        with self._lock:
            migrate(self._conn, [
                (1, [
                    "CREATE TABLE IF NOT EXISTS pinned_delivery ("
                    " candidate_id INTEGER PRIMARY KEY,"
                    " lane TEXT NOT NULL,"  # channel | dm
                    " destination TEXT NOT NULL,"
                    " subject_id TEXT NOT NULL,"
                    " presentations INTEGER NOT NULL DEFAULT 0,"
                    " failures INTEGER NOT NULL DEFAULT 0,"
                    " next_due_at REAL NOT NULL,"
                    " status TEXT NOT NULL,"  # active|exhausted|failed|closed|expired
                    " created_at REAL NOT NULL,"
                    " expires_at REAL NOT NULL,"
                    " last_result TEXT NOT NULL DEFAULT '')",
                ]),
                (2, [
                    "CREATE TABLE IF NOT EXISTS pinned_presentations ("
                    " message_id TEXT PRIMARY KEY,"
                    " candidate_id INTEGER NOT NULL,"
                    " presented_at REAL NOT NULL)",
                    "CREATE INDEX IF NOT EXISTS"
                    " idx_pinned_presentations_candidate"
                    " ON pinned_presentations(candidate_id)",
                ]),
            ], namespace="edge.pinned_delivery")

    # -- 登録 ----------------------------------------------------------
    def enqueue(self, candidate: dict, now: float) -> dict:
        """確認待ち候補を配送台帳へ積む。同一候補は冪等。

        candidate は registry.candidate() の公開参照
        （id / channel_id / subject_id / proposer_id / expires_at）。
        """
        candidate_id = int(candidate["id"])
        subject_id = str(candidate["subject_id"])
        if str(candidate["proposer_id"]) == subject_id:
            lane, destination = "channel", str(candidate["channel_id"])
        else:
            lane, destination = "dm", f"dm:{subject_id}"
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO pinned_delivery (candidate_id,"
                " lane, destination, subject_id, next_due_at, status,"
                " created_at, expires_at)"
                " VALUES (?, ?, ?, ?, ?, 'active', ?, ?)",
                (candidate_id, lane, destination, subject_id,
                 float(now), float(now), float(candidate["expires_at"])))
            self._conn.commit()
            return self._row_locked(candidate_id)

    def _row_locked(self, candidate_id: int) -> dict:
        row = self._conn.execute(
            f"SELECT {', '.join(_COLUMNS)} FROM pinned_delivery"
            " WHERE candidate_id = ?", (int(candidate_id),)).fetchone()
        if row is None:
            raise ValueError(f"unknown delivery candidate: {candidate_id}")
        return dict(zip(_COLUMNS, row))

    def status_of(self, candidate_id: int) -> dict | None:
        with self._lock:
            try:
                return self._row_locked(candidate_id)
            except ValueError:
                return None

    # -- 提示 ----------------------------------------------------------
    def _expire_locked(self, now: float) -> None:
        self._conn.execute(
            "UPDATE pinned_delivery SET status = 'expired'"
            " WHERE status = 'active' AND expires_at <= ?", (float(now),))
        self._conn.commit()

    def due(self, now: float) -> tuple[dict, ...]:
        """提示期限が来た行だけを返す。期限前の行には触らない。"""
        with self._lock:
            self._expire_locked(now)
            rows = self._conn.execute(
                f"SELECT {', '.join(_COLUMNS)} FROM pinned_delivery"
                " WHERE status = 'active' AND next_due_at <= ?"
                " AND expires_at > ? ORDER BY candidate_id",
                (float(now), float(now))).fetchall()
            return tuple(dict(zip(_COLUMNS, r)) for r in rows)

    def tick(self, now: float, deliver_fn: DeliverFn) -> list[dict]:
        """期限の来た確認質問を提示し、結果を台帳へ記録する。

        deliver_fn は実配送（署名・guard・egress）の結果を返す。
        "delivered" で提示回数を進め、"closed"（候補が確定・棄却・
        失効済み）で台帳を閉じ、それ以外は失敗として backoff する。
        """
        results = []
        for row in self.due(now):
            try:
                outcome = str(deliver_fn(dict(row)))
            except Exception as exc:  # 配送失敗で後続を止めない
                outcome = f"error:{type(exc).__name__}"
            results.append(self._record(row, outcome, now))
        return results

    def _record(self, row: dict, outcome: str, now: float) -> dict:
        candidate_id = int(row["candidate_id"])
        with self._lock:
            current = self._row_locked(candidate_id)
            if current["status"] != "active":
                return {**current, "outcome": outcome}
            if outcome == "delivered":
                presentations = int(current["presentations"]) + 1
                if presentations >= len(self._offsets):
                    status, next_due = "exhausted", float(now)
                else:
                    status = "active"
                    next_due = float(current["created_at"]) + \
                        self._offsets[presentations]
                    # 遅れて提示された場合も次回を過去へ置かない。
                    next_due = max(next_due, float(now) + 60.0)
                self._conn.execute(
                    "UPDATE pinned_delivery SET presentations = ?,"
                    " failures = 0, next_due_at = ?, status = ?,"
                    " last_result = ? WHERE candidate_id = ?",
                    (presentations, next_due, status, outcome,
                     candidate_id))
            elif outcome == "closed":
                self._conn.execute(
                    "UPDATE pinned_delivery SET status = 'closed',"
                    " last_result = ? WHERE candidate_id = ?",
                    (outcome, candidate_id))
            else:
                failures = int(current["failures"]) + 1
                status = "failed" if failures >= self._max_failures \
                    else "active"
                self._conn.execute(
                    "UPDATE pinned_delivery SET failures = ?,"
                    " next_due_at = ?, status = ?, last_result = ?"
                    " WHERE candidate_id = ?",
                    (failures, float(now) + self._backoff, status,
                     outcome, candidate_id))
            self._conn.commit()
            return {**self._row_locked(candidate_id), "outcome": outcome}

    # -- 提示メッセージID（reply_to照合） ------------------------------
    def record_presentation(self, candidate_id: int, message_id: str,
                            now: float) -> None:
        """配送済み確認質問のメッセージIDを候補へ紐付ける。

        同じメッセージIDが別候補へ付け替わることはない（先勝ち）。
        空ID（送信先がIDを返さない）は記録しない。その提示への
        返信は照合できず、回答は安全側に倒れる。
        """
        mid = str(message_id or "").strip()
        if not mid:
            return
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO pinned_presentations"
                " (message_id, candidate_id, presented_at)"
                " VALUES (?, ?, ?)",
                (mid, int(candidate_id), float(now)))
            self._conn.commit()

    def candidate_for_message(self, message_id: str) -> int | None:
        """返信先メッセージIDに対応する候補ID。無ければ None。"""
        mid = str(message_id or "").strip()
        if not mid:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT candidate_id FROM pinned_presentations"
                " WHERE message_id = ?", (mid,)).fetchone()
        return int(row[0]) if row is not None else None

    def presentations_of(self, candidate_id: int) -> tuple[str, ...]:
        """候補へ紐付いた提示メッセージID（古い順）。観測・検証用。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT message_id FROM pinned_presentations"
                " WHERE candidate_id = ? ORDER BY presented_at, message_id",
                (int(candidate_id),)).fetchall()
        return tuple(str(r[0]) for r in rows)

    # -- 終了・削除 ------------------------------------------------------
    def close(self, candidate_id: int, reason: str = "closed") -> None:
        """候補の確定・棄却に合わせて配送を止める。"""
        with self._lock:
            self._conn.execute(
                "UPDATE pinned_delivery SET status = 'closed',"
                " last_result = ? WHERE candidate_id = ?"
                " AND status = 'active'", (reason, int(candidate_id)))
            self._conn.commit()

    def delete_subject(self, subject_id: str) -> int:
        """削除請求: 本人宛ての配送台帳行と提示ID紐付けを消す。"""
        with self._lock:
            self._conn.execute(
                "DELETE FROM pinned_presentations WHERE candidate_id IN"
                " (SELECT candidate_id FROM pinned_delivery"
                "  WHERE subject_id = ?)", (subject_id,))
            cur = self._conn.execute(
                "DELETE FROM pinned_delivery WHERE subject_id = ?",
                (subject_id,))
            self._conn.commit()
            return cur.rowcount

    def close_db(self) -> None:
        with self._lock:
            self._conn.close()
