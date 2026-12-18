"""edge.consent: 同意記録と撤回状態の正本。

責務: 同意の付与・撤回・照会だけを行う。音声処理もロール操作もしない。
所有state: 同意記録テーブル（このモジュールだけが書き換える）。
公開API: grant(user, scope, at) / revoke(user, scope, at)
         / is_consented(user, scope, at=None) / history(user, scope)
         （at指定時はその時点で同意中だったかを履歴から判定する。
           区間開始前の同意を、後からの同意で遡って正当化しないため）
         / purge_expired(now, contract_ended_at, grace_seconds)
         / delete_user(user_id) / count_user(user_id) / summary()
"""
from __future__ import annotations

import threading

from shared.storage import connect, migrate


class ConsentStore:
    def __init__(self, db_path: str = ":memory:") -> None:
        self._conn = connect(db_path)
        self._lock = threading.Lock()
        with self._lock:
            migrate(self._conn, [(1, [
                "CREATE TABLE IF NOT EXISTS consent ("
                " id INTEGER PRIMARY KEY AUTOINCREMENT,"
                " user_id TEXT NOT NULL,"
                " scope TEXT NOT NULL,"
                " action TEXT NOT NULL CHECK(action IN ('grant','revoke')),"
                " at REAL NOT NULL)",
                "CREATE INDEX IF NOT EXISTS idx_consent_user_scope"
                " ON consent(user_id, scope, id DESC)",
            ])], namespace="edge.consent")

    def _append(self, user_id: str, scope: str, action: str,
                at: float) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT INTO consent(user_id, scope, action, at)"
                " VALUES (?, ?, ?, ?)",
                (user_id, scope, action, float(at)))
            self._conn.commit()

    def grant(self, user_id: str, scope: str, at: float) -> None:
        self._append(user_id, scope, "grant", at)

    def revoke(self, user_id: str, scope: str, at: float) -> None:
        self._append(user_id, scope, "revoke", at)

    def is_consented(self, user_id: str, scope: str,
                     at: float | None = None,
                     through: float | None = None) -> bool:
        """同意中なら True。記録なしは False。

        at=None では最新の記録で判定する。at指定時は、その時刻までに
        付いた最新の記録で判定する（同時刻の記録は付いた順序で決まる。
        同意と撤回が同じ時刻なら後から付いた方が勝つ）。
        through指定時は、区間 [at, through) の間ずっと同意が続いて
        いたかを見る。区間中に撤回して再同意した場合も、撤回中の
        音声を含むため False になる。発話区間全体が同意で覆われて
        いるかを見るために使う。
        """
        if through is not None and (at is None
                                    or float(through) < float(at)):
            raise ValueError("through requires at <= through")
        with self._lock:
            if at is None:
                row = self._conn.execute(
                    "SELECT action FROM consent"
                    " WHERE user_id = ? AND scope = ?"
                    " ORDER BY id DESC LIMIT 1",
                    (user_id, scope)).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT action FROM consent"
                    " WHERE user_id = ? AND scope = ? AND at <= ?"
                    " ORDER BY at DESC, id DESC LIMIT 1",
                    (user_id, scope, float(at))).fetchone()
            if not (row and row[0] == "grant"):
                return False
            if through is None:
                return True
            revoked = self._conn.execute(
                "SELECT 1 FROM consent"
                " WHERE user_id = ? AND scope = ? AND action = 'revoke'"
                " AND at > ? AND at < ? LIMIT 1",
                (user_id, scope, float(at), float(through))).fetchone()
            return revoked is None

    def history(self, user_id: str, scope: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT action, at FROM consent"
                " WHERE user_id = ? AND scope = ? ORDER BY id ASC",
                (user_id, scope)).fetchall()
        return [{"action": a, "at": float(t)} for a, t in rows]

    def purge_expired(self, now: float,
                      contract_ended_at: float | None,
                      grace_seconds: float = 90 * 86400.0) -> int:
        """契約期間中＋終了後猶予を過ぎた同意記録を削除する。

        契約継続中（contract_ended_at=None）と猶予期間内は
        同意の証明として一切消さない。猶予を過ぎたら、契約終了
        時点までの記録を削除する。終了後に付いた記録（再契約等）は
        対象外として残す。
        """
        if contract_ended_at is None:
            return 0
        if float(now) <= float(contract_ended_at) + float(grace_seconds):
            return 0
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM consent WHERE at <= ?",
                (float(contract_ended_at),))
            self._conn.commit()
            return cur.rowcount

    def delete_user(self, user_id: str) -> int:
        """対象ユーザーの同意記録を全て消して件数を返す。

        通常のメンバー削除請求では同意証明として保持するため使わず、
        契約終了後の完全削除など、記録自体を消す場合にだけ使う。
        """
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM consent WHERE user_id = ?", (user_id,))
            self._conn.commit()
            return cur.rowcount

    def summary(self) -> dict:
        """現在の同意状態の集計（件数のみ。user_id・scope名は出さない）。

        (user, scope)ごとの最新記録で判定する。再起動後も台帳から
        そのまま数えられるため、状態表示の現在値の正本になる。
        """
        with self._lock:
            rows = self._conn.execute(
                "SELECT action, COUNT(*) FROM consent WHERE id IN"
                " (SELECT MAX(id) FROM consent GROUP BY user_id, scope)"
                " GROUP BY action").fetchall()
        counts = {str(a): int(n) for a, n in rows}
        return {"current_granted": counts.get("grant", 0),
                "current_revoked": counts.get("revoke", 0)}

    def count_user(self, user_id: str) -> int:
        with self._lock:
            return int(self._conn.execute(
                "SELECT COUNT(*) FROM consent WHERE user_id = ?",
                (user_id,)).fetchone()[0])

    def close(self) -> None:
        with self._lock:
            self._conn.close()
