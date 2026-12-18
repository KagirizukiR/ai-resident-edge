"""integration.dead_letter: dead letter滞留の整理経路（配布対象）。

第273波でdead_letter_backlogの発生・解消はescalation報告へ
接続したが、滞留そのものを整理する経路が無く、運用側が
再投入・整理して件数を0に戻す手段が無かった（残件1）。また
Core長期停止では事象報告ack自体がdead letter化し得た（残件2）。
本モジュールはその整理経路を持つ。

滞留の種別と保存形式（原本確認に基づく）:
- egress: edge.egress outbox（SQLite、status=dead_letter）。
  指示本文を含むため一覧には出さない。再送は冪等キー維持で
  pendingへ戻し、実送信は既存PendingWorker経路。期限切れ指示は
  expires_atが署名対象で延ばせないため再送を拒否し破棄へ回す。
- ack: integration.worker ack_outbox（SQLite、
  state=dead_letter）。メタデータのみ。再送はrequest_id維持で
  pendingへ戻し、実送信は既存flush。事象報告ackの滞留も
  ここから再送でき、Core復旧後にescalationが届く。
- pending: adapterが試行上限で放棄した候補の墓標。候補本文・
  文脈は保持しておらず、最終判断（pending_dead_letter）も
  確定済みのため再送はできない（再判定は二重判断になる）。
  破棄のみ可能。従来メモリ保持だった墓標を本モジュールの
  テーブルへ永続化し、再起動後・別プロセスからも整理できる。

整理操作の契約:
- 一覧は種別・件数・最古時刻・理由コード（と対象キー・試行
  回数等のメタデータ）だけ。本文・宛先は表示しない。
- 再送・破棄は運用者の明示操作のみ。運用者名と理由コード
  （列挙）が必須で、自由文の理由は受け付けない。例外は429
  （reason_code=rate_limited）で滞留したegress指示の自動再送
  （第290波、暫定実装・判断10未承認、既定無効で常駐入口の設定
  edge.rest_polling.auto_resend_rate_limited_dead_letter=true
  の時だけ常駐側が呼ぶ）であり、共有ゲートのRetry-After解除後
  かつ指示TTL（expires_at）内の分だけを、同じ冪等キー・再送
  上限3回・最小間隔60秒の既存契約内でpendingへ戻す。TTL切れは
  自動再送も自動破棄もせず、運用者の破棄整理（stale_expired）
  へ残す。自動再送は監査へ action=auto_resend・
  operator=auto:rate-limit・理由コード rate_limit_cleared で
  記録し、運用者操作と区別する（この理由コードは運用者CLI
  からは使えない）。
- 再送には回数上限と最小間隔がある（所有モジュールが強制）。
- 破棄は本文・metadataを消去し、冪等キー／request_idの墓標
  だけ残して再投稿・復活を防ぐ。
- 全操作を監査テーブルへ記録する（誰が・いつ・何件・理由・
  結果コード。本文・対象キーは記録しない）。監査行はhash連鎖
  （前行hash＋行内容hash、第275波）で結び、改竄・欠落・順序
  入替を verify_audit で検知する。連鎖化前に書かれた旧行は
  推定でhashを生成せず、移行時点で件数と内容digestをアンカー
  表へ明示記録して連鎖開始点とする（アンカー後の旧行改変は
  digest不一致で検知する。移行前の改変は検知できない）。
- 整理操作・verifyのたびに監査要約（件数・直近hash・verify
  結果のみ。本文・運用者名なし）をack outboxへ預け、Core台帳
  へ外部アンカーとして記録する経路へ接続する。記録可否は
  Core側単一設定（core.shadow_probe.enabled、既定false）が
  決め、Edge側に切替は置かない。
- 整理後に滞留を数え直し、dead_letter_backlogの状態遷移を
  reporterへ観測させる。件数が0になればresolved報告が
  ack outboxへ預けられ、第273波の経路でCoreへ届く。
  別プロセス（整理CLI）で整理した分は、常駐側の
  PendingWorker観測（egressはDB同期、ack・pending墓標は
  DB直読）が拾って同じくresolvedへ遷移させる。
"""
from __future__ import annotations

import hashlib
import json
import threading

from shared.storage import connect, migrate

__all__ = ["AUDIT_CHAIN_ANCHOR_PREFIX", "AUTO_RESEND_ACTION",
           "AUTO_RESEND_OPERATOR", "AUTO_RESEND_REASON_CODE",
           "DEAD_LETTER_KINDS", "DISCARD_REASON_CODES",
           "MAX_REQUEUES", "MIN_REQUEUE_INTERVAL_SECONDS",
           "RESEND_REASON_CODES", "DeadLetterOps",
           "DeadLetterStore", "audit_row_hash"]

DEAD_LETTER_KINDS = ("egress", "ack", "pending")

# 再送・破棄の理由コード列挙。自由文は監査へ残さない。
RESEND_REASON_CODES = (
    "core_recovered", "gateway_recovered",
    "transient_failure_cleared", "operator_retry")
DISCARD_REASON_CODES = (
    "stale_expired", "superseded", "no_longer_needed",
    "duplicate_confirmed")

# 429 dead letter自動再送（第290波、暫定実装・判断10未承認）の
# 監査印。運用者名・理由コードの列挙には入れず、自動経路だけが
# 使う（運用者が自動再送を名乗って監査を汚せない）。
AUTO_RESEND_ACTION = "auto_resend"
AUTO_RESEND_OPERATOR = "auto:rate-limit"
AUTO_RESEND_REASON_CODE = "rate_limit_cleared"

# 再送上限・最小間隔。運用者操作でも配送先・Coreを無制限に
# 叩かないための機械的上限であり、CLI引数では緩められない。
MAX_REQUEUES = 3
MIN_REQUEUE_INTERVAL_SECONDS = 60.0


# 連鎖先頭行の prev_hash 接頭辞。実体は
# "anchor:<旧行件数>:<旧行digest>" で、連鎖開始点を値自体に明示する。
AUDIT_CHAIN_ANCHOR_PREFIX = "anchor:"

_AUDIT_FIELDS = ("id", "at", "operator", "action", "kind",
                 "target_count", "reason_code", "result_code")


def _canonical(obj) -> bytes:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":")).encode("utf-8")


def audit_row_hash(row: dict, prev_hash: str) -> str:
    """監査1行の内容hash（前行hash＋行内容の正規化表現）。

    id を含めるため、行の入替・id付け替えでも不一致になる。
    本文・対象キーは監査行自体に無いためhashにも入らない。
    """
    body = {name: row[name] for name in _AUDIT_FIELDS}
    body["prev_hash"] = str(prev_hash)
    return hashlib.sha256(_canonical(body)).hexdigest()


def _legacy_digest(rows: list[dict]) -> str:
    """連鎖化前の旧行群のdigest（アンカー用。行hashの推定生成ではない）。"""
    body = [{name: row[name] for name in _AUDIT_FIELDS} for row in rows]
    return hashlib.sha256(_canonical(body)).hexdigest()


class DeadLetterStore:
    """pending墓標と整理監査の所有テーブル（同一edge.db）。"""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._lock = threading.Lock()
        self._conn = connect(db_path)
        with self._lock:
            migrate(self._conn, [(1, [
                "CREATE TABLE IF NOT EXISTS pending_dead_letters ("
                " event_id TEXT PRIMARY KEY,"
                " attempts INTEGER NOT NULL DEFAULT 0,"
                " reason TEXT NOT NULL DEFAULT '',"
                " at REAL NOT NULL DEFAULT 0)",
                "CREATE TABLE IF NOT EXISTS dead_letter_audit ("
                " id INTEGER PRIMARY KEY AUTOINCREMENT,"
                " at REAL NOT NULL, operator TEXT NOT NULL,"
                " action TEXT NOT NULL, kind TEXT NOT NULL,"
                " target_count INTEGER NOT NULL,"
                " reason_code TEXT NOT NULL,"
                " result_code TEXT NOT NULL)",
            ]), (2, [
                # 監査hash連鎖（第275波）。既存行の prev_hash /
                # row_hash は空のまま（推定生成しない）。連鎖開始点
                # はアンカー表へ移行時点で明示し、pending行を
                # migration自体が置くことで、アンカー行の事後削除を
                # 「未移行」と取り違えず改竄として検知できる。
                "ALTER TABLE dead_letter_audit ADD COLUMN"
                " prev_hash TEXT NOT NULL DEFAULT ''",
                "ALTER TABLE dead_letter_audit ADD COLUMN"
                " row_hash TEXT NOT NULL DEFAULT ''",
                "CREATE TABLE IF NOT EXISTS"
                " dead_letter_audit_chain ("
                " id INTEGER PRIMARY KEY CHECK(id = 1),"
                " state TEXT NOT NULL,"
                " legacy_count INTEGER NOT NULL DEFAULT 0,"
                " legacy_digest TEXT NOT NULL DEFAULT '')",
                "INSERT OR IGNORE INTO dead_letter_audit_chain"
                "(id, state) VALUES (1, 'pending')",
            ])], namespace="integration.dead_letter")
            self._fill_anchor_locked()

    # -- pending墓標 ---------------------------------------------------
    def add_pending_dead(self, event_id: str, attempts: int,
                         reason: str, at: float) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO pending_dead_letters"
                "(event_id, attempts, reason, at) VALUES (?, ?, ?, ?)",
                (str(event_id), int(attempts), str(reason), float(at)))
            self._conn.commit()

    def pending_dead_letters(self) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT event_id, attempts, reason, at"
                " FROM pending_dead_letters ORDER BY at, event_id"
            ).fetchall()
        return [{"event_id": r[0], "attempts": int(r[1]),
                 "reason": r[2], "at": float(r[3])} for r in rows]

    def discard_pending_dead(self, event_id: str) -> bool:
        with self._lock:
            cursor = self._conn.execute(
                "DELETE FROM pending_dead_letters WHERE event_id = ?",
                (str(event_id),))
            self._conn.commit()
            return cursor.rowcount > 0

    # -- 監査（hash連鎖、第275波） -------------------------------------
    def _fill_anchor_locked(self) -> None:
        """移行直後のpendingアンカーへ旧行の件数・digestを明示記録する。

        旧行へhashを推定生成はしない。アンカー確定後の旧行の
        改変・削除・追加は verify_audit のdigest不一致で検知する。
        別プロセスと競合してもBEGIN IMMEDIATEで直列化し、二重に
        アンカーを書き換えない（確定済みなら何もしない）。
        """
        row = self._conn.execute(
            "SELECT state FROM dead_letter_audit_chain WHERE id = 1"
        ).fetchone()
        if row is None or row[0] != "pending":
            return
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            row = self._conn.execute(
                "SELECT state FROM dead_letter_audit_chain WHERE id = 1"
            ).fetchone()
            if row is not None and row[0] == "pending":
                legacy = self._audit_rows_locked()
                legacy = [r for r in legacy if not r["row_hash"]]
                self._conn.execute(
                    "UPDATE dead_letter_audit_chain SET state = 'anchored',"
                    " legacy_count = ?, legacy_digest = ? WHERE id = 1",
                    (len(legacy), _legacy_digest(legacy)))
            self._conn.commit()
        except BaseException:
            self._conn.rollback()
            raise

    def _audit_rows_locked(self) -> list[dict]:
        rows = self._conn.execute(
            "SELECT id, at, operator, action, kind, target_count,"
            " reason_code, result_code, prev_hash, row_hash"
            " FROM dead_letter_audit ORDER BY id").fetchall()
        return [{"id": int(r[0]), "at": float(r[1]), "operator": r[2],
                 "action": r[3], "kind": r[4],
                 "target_count": int(r[5]), "reason_code": r[6],
                 "result_code": r[7], "prev_hash": r[8] or "",
                 "row_hash": r[9] or ""} for r in rows]

    def _anchor_locked(self) -> dict | None:
        row = self._conn.execute(
            "SELECT state, legacy_count, legacy_digest"
            " FROM dead_letter_audit_chain WHERE id = 1").fetchone()
        if row is None:
            return None
        return {"state": row[0], "legacy_count": int(row[1]),
                "legacy_digest": row[2] or ""}

    @staticmethod
    def _anchor_value(anchor: dict) -> str:
        return (f"{AUDIT_CHAIN_ANCHOR_PREFIX}{anchor['legacy_count']}:"
                f"{anchor['legacy_digest']}")

    def record_audit(self, *, at: float, operator: str, action: str,
                     kind: str, target_count: int, reason_code: str,
                     result_code: str) -> dict:
        """監査行をhash連鎖の末尾へ追加し、追加行を返す。

        前行hashの読取りと挿入をBEGIN IMMEDIATEで直列化し、
        常駐と整理CLIが同時に書いても連鎖が分岐しない。idは
        AUTOINCREMENTで先に確定させてから内容hashへ含める
        （同一トランザクション内でrow_hashを埋める）。
        アンカーが欠けている（削除された）場合は連鎖を勝手に
        再開せず例外にする。整理操作自体は済んでいるため、
        呼び出し側で可視化される（黙って無監査にしない）。
        """
        with self._lock:
            self._fill_anchor_locked()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                anchor = self._anchor_locked()
                if anchor is None or anchor["state"] != "anchored":
                    raise RuntimeError(
                        "dead letter audit chain anchor is missing")
                last = self._conn.execute(
                    "SELECT row_hash FROM dead_letter_audit"
                    " ORDER BY id DESC LIMIT 1").fetchone()
                prev_hash = (last[0] if last and last[0]
                             else self._anchor_value(anchor))
                cursor = self._conn.execute(
                    "INSERT INTO dead_letter_audit"
                    "(at, operator, action, kind, target_count,"
                    " reason_code, result_code, prev_hash, row_hash)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?, ?, '')",
                    (float(at), str(operator), str(action), str(kind),
                     int(target_count), str(reason_code),
                     str(result_code), prev_hash))
                row = {"id": int(cursor.lastrowid), "at": float(at),
                       "operator": str(operator), "action": str(action),
                       "kind": str(kind),
                       "target_count": int(target_count),
                       "reason_code": str(reason_code),
                       "result_code": str(result_code)}
                row_hash = audit_row_hash(row, prev_hash)
                self._conn.execute(
                    "UPDATE dead_letter_audit SET row_hash = ?"
                    " WHERE id = ?", (row_hash, row["id"]))
                self._conn.commit()
            except BaseException:
                self._conn.rollback()
                raise
        return {**row, "prev_hash": prev_hash, "row_hash": row_hash}

    def verify_audit(self) -> dict:
        """監査連鎖を検証する（改竄・欠落・順序入替の検知）。

        戻り値は件数・直近hash・結果コード・問題コード列挙のみで、
        監査本文（運用者名等）は含めない。末尾行の切り捨ては
        連鎖だけでは検知できないため、Core台帳へ報告済みの
        直近hash・件数との照合（Core側の後退検知）と組み合わせる。
        """
        with self._lock:
            self._fill_anchor_locked()
            anchor = self._anchor_locked()
            rows = self._audit_rows_locked()
        problems: list[str] = []
        legacy = [r for r in rows if not r["row_hash"]]
        chained = [r for r in rows if r["row_hash"]]
        if anchor is None:
            problems.append("anchor_missing")
        elif anchor["state"] != "anchored":
            problems.append("anchor_pending")
        # 旧行は連鎖行より前にだけ現れる（後から紛れ込んだ
        # hash無し行・旧行へのhash後付けは改竄として扱う）。
        seen_chained = False
        for row in rows:
            if row["row_hash"]:
                seen_chained = True
            elif seen_chained:
                problems.append("unhashed_row_after_chain")
                break
        if anchor is not None and anchor["state"] == "anchored":
            if len(legacy) != anchor["legacy_count"] or \
                    _legacy_digest(legacy) != anchor["legacy_digest"]:
                problems.append("legacy_rows_modified")
            expected_prev = self._anchor_value(anchor)
            for row in chained:
                if row["prev_hash"] != expected_prev:
                    problems.append("prev_hash_mismatch")
                    break
                if audit_row_hash(row, row["prev_hash"]) != \
                        row["row_hash"]:
                    problems.append("row_hash_mismatch")
                    break
                expected_prev = row["row_hash"]
        head_hash = chained[-1]["row_hash"] if chained else ""
        return {
            "ok": not problems,
            "verify_code": "ok" if not problems else "tamper_detected",
            "audit_count": len(rows),
            "chained_count": len(chained),
            "legacy_count": len(legacy),
            "head_hash": head_hash,
            "problems": problems,
        }

    def audit_summary(self) -> dict:
        """Core報告用の監査要約（件数・直近hash・verify結果のみ）。"""
        result = self.verify_audit()
        return {name: result[name] for name in (
            "audit_count", "chained_count", "legacy_count",
            "head_hash", "verify_code")}

    def auto_resend_summary(self) -> dict:
        """自動再送の監査集計（status露出用。再起動後も監査が正本）。"""
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(target_count), 0),"
                " COALESCE(MAX(at), 0) FROM dead_letter_audit"
                " WHERE action = ?", (AUTO_RESEND_ACTION,)).fetchone()
        return {"batches": int(row[0]), "total": int(row[1]),
                "last_at": float(row[2] or 0.0)}

    def audit_log(self, limit: int = 100) -> list[dict]:
        with self._lock:
            rows = self._audit_rows_locked()
        return rows[-max(1, int(limit)):]

    def close(self) -> None:
        with self._lock:
            self._conn.close()


class DeadLetterOps:
    """滞留の一覧・再送・破棄・監査を束ねる運用経路。

    egress / ack_outbox は所有モジュールの実物（常駐側でも
    整理CLI側でもよい。どちらも同じDBを指す）。store は
    pending墓標と監査の所有者。reporter は任意で、注入時は
    整理直後に滞留遷移を観測させる（常駐側）。未注入
    （整理CLI）では常駐側PendingWorkerの次回観測が拾う。
    """

    def __init__(self, egress, ack_outbox, store: DeadLetterStore,
                 reporter=None) -> None:
        self._egress = egress
        self._ack_outbox = ack_outbox
        self._store = store
        self._reporter = reporter
        # 監査要約のCore報告（ack outbox預け入れ）失敗件数。
        # 失敗しても整理・監査自体は巻き戻さず、件数で可視化する
        # （escalation報告と同じ既存契約）。
        self.audit_report_failures = 0
        self.audit_reports_enqueued = 0

    # -- 一覧 ----------------------------------------------------------
    def list(self, now: float, kind: str | None = None) -> dict:
        """種別ごとの滞留メタデータ。本文・宛先は含めない。"""
        kinds = (kind,) if kind else DEAD_LETTER_KINDS
        for name in kinds:
            if name not in DEAD_LETTER_KINDS:
                raise ValueError(f"unknown dead letter kind: {name}")
        result: dict[str, dict] = {}
        for name in kinds:
            items = self._items(name, now)
            reason_codes: dict[str, int] = {}
            for item in items:
                code = item["reason_code"] or "unknown"
                reason_codes[code] = reason_codes.get(code, 0) + 1
            result[name] = {
                "count": len(items),
                "oldest_at": min((i["at"] for i in items),
                                 default=None),
                "reason_codes": reason_codes,
                "items": items,
            }
        return result

    def summary(self, now: float) -> dict:
        """status表示用。種別・件数・最古時刻・理由コードのみ。"""
        listing = self.list(now)
        return {
            "total": sum(v["count"] for v in listing.values()),
            "kinds": {name: {"count": v["count"],
                              "oldest_at": v["oldest_at"],
                              "reason_codes": v["reason_codes"]}
                      for name, v in listing.items()},
        }

    def backlog_count(self, now: float) -> int:
        return int(self.summary(now)["total"])

    def _items(self, kind: str, now: float) -> list[dict]:
        if kind == "egress":
            return self._egress.dead_letter_records(now)
        if kind == "ack":
            return [{
                "key": row["request_id"],
                "at": float(row["dead_letter_at"]),
                "attempts": int(row["send_attempts"]),
                "reason_code": str(row["last_error"] or row["status"]),
                "requeue_count": int(row["requeue_count"]),
                "status": str(row["status"]),
            } for row in self._ack_outbox.dead_letters()]
        return [{
            "key": row["event_id"],
            "at": float(row["at"]),
            "attempts": int(row["attempts"]),
            "reason_code": str(row["reason"]),
            "requeue_count": 0,
            "resendable": False,
        } for row in self._store.pending_dead_letters()]

    # -- 再送・破棄 ------------------------------------------------------
    def resend(self, kind: str, key: str | None, *, operator: str,
               reason_code: str, now: float) -> dict:
        """滞留を再送経路へ戻す。key=None はその種別の全件。

        実送信は行わない（egressはPendingWorkerのretry_pending、
        ackはflushが送る）。pending墓標は再送不可として拒否する。
        """
        self._validate(kind, operator, reason_code,
                       RESEND_REASON_CODES)
        return self._apply("resend", kind, key, operator=operator,
                           reason_code=reason_code, now=now)

    def discard(self, kind: str, key: str | None, *, operator: str,
                reason_code: str, now: float) -> dict:
        """滞留を破棄する。key=None はその種別の全件。

        理由コード必須（列挙外・欠落はValueErrorで拒否し、
        状態は変えない）。本文・metadataは消去され墓標が残る。
        """
        self._validate(kind, operator, reason_code,
                       DISCARD_REASON_CODES)
        return self._apply("discard", kind, key, operator=operator,
                           reason_code=reason_code, now=now)

    @staticmethod
    def _validate(kind: str, operator: str, reason_code: str,
                  allowed: tuple[str, ...]) -> None:
        if kind not in DEAD_LETTER_KINDS:
            raise ValueError(f"unknown dead letter kind: {kind}")
        operator = str(operator or "").strip()
        if not operator or len(operator) > 64 or any(
                ord(c) < 0x20 for c in operator):
            raise ValueError("operator is required (max 64 chars)")
        if reason_code not in allowed:
            raise ValueError(
                f"reason_code must be one of {allowed}: "
                f"{reason_code!r}")

    def _apply(self, action: str, kind: str, key: str | None, *,
               operator: str, reason_code: str, now: float) -> dict:
        keys = [key] if key else [
            item["key"] for item in self._items(kind, now)]
        succeeded: list[str] = []
        refused: list[dict] = []
        for target in keys:
            outcome = self._apply_one(action, kind, target, now)
            if outcome["ok"]:
                succeeded.append(target)
            else:
                refused.append({"key": target, "code": outcome["code"]})
        result_code = "ok" if not refused else (
            "partial" if succeeded else "refused")
        self._store.record_audit(
            at=now, operator=str(operator).strip(), action=action,
            kind=kind, target_count=len(succeeded),
            reason_code=reason_code, result_code=result_code)
        audit = self._report_audit_summary(now)
        backlog = self.backlog_count(now)
        if self._reporter is not None:
            # 滞留が0になればresolved、残ればactive継続を観測させる
            # （遷移時だけ報告される。第273波の状態遷移）。
            self._reporter.observe(
                "dead_letter_backlog", backlog > 0,
                "dead_letter_backlog", now)
        return {"ok": not refused, "action": action, "kind": kind,
                "succeeded": len(succeeded), "refused": refused,
                "backlog_after": backlog, "audit": audit}

    def _apply_one(self, action: str, kind: str, key: str,
                   now: float) -> dict:
        if kind == "pending":
            if action == "resend":
                # 候補本文を保持しておらず最終判断も確定済み。
                # 再判定は二重判断になるため再送は受け付けない。
                return {"ok": False, "code": "not_resendable"}
            if self._store.discard_pending_dead(key):
                return {"ok": True, "code": "discarded"}
            return {"ok": False, "code": "not_found"}
        owner = self._egress if kind == "egress" else self._ack_outbox
        if action == "resend":
            return owner.requeue_dead_letter(
                key, now, max_requeues=MAX_REQUEUES,
                min_interval_seconds=MIN_REQUEUE_INTERVAL_SECONDS)
        return owner.discard_dead_letter(key, now)

    def auto_resend_rate_limited(
            self, now: float, *, rate_limited_until: float,
            auth_failed: bool = False) -> dict:
        """429で滞留したegress指示をTTL内だけ自動で再送へ戻す。

        第290波（暫定実装・判断10未承認）。呼び出し可否（設定の
        既定無効・REST送信有効時だけ）は常駐入口が決め、ここは
        機械条件だけを強制する: 共有ゲート解除済み
        （now >= rate_limited_until）かつ認証失敗でないこと、
        reason_code=rate_limited のegress滞留だけが対象である
        こと、指示TTL（expires_at）内であること。再送自体は既存
        requeue_dead_letter（冪等キー維持・上限3回・最小間隔
        60秒・期限切れ拒否）を通し、実送信はPendingWorkerの
        retry_pending が同じ周期で行う。TTL切れは自動再送も
        自動破棄もせず運用者の破棄整理へ残す（expired_skipped
        として数えるだけ）。上限到達・間隔不足の拒否は数えて
        返すが監査へは書かない（周期ごとに監査連鎖を膨らませ
        ない）。実際に再送へ戻した分だけを action=auto_resend
        の監査行（hash連鎖・Core要約報告つき）へ残す。
        """
        result = {"ok": True, "action": AUTO_RESEND_ACTION,
                  "kind": "egress", "succeeded": 0, "refused": [],
                  "expired_skipped": 0, "gate": "open"}
        if auth_failed:
            result.update(ok=False, gate="auth_failed")
            return result
        if float(now) < float(rate_limited_until):
            result.update(ok=False, gate="rate_limited")
            return result
        succeeded: list[str] = []
        for item in self._items("egress", now):
            if item["reason_code"] != "rate_limited":
                continue
            if item["expired"]:
                result["expired_skipped"] += 1
                continue
            outcome = self._egress.requeue_dead_letter(
                item["key"], now, max_requeues=MAX_REQUEUES,
                min_interval_seconds=MIN_REQUEUE_INTERVAL_SECONDS)
            if outcome["ok"]:
                succeeded.append(item["key"])
            else:
                result["refused"].append(
                    {"key": item["key"], "code": outcome["code"]})
        result["succeeded"] = len(succeeded)
        if succeeded:
            self._store.record_audit(
                at=now, operator=AUTO_RESEND_OPERATOR,
                action=AUTO_RESEND_ACTION, kind="egress",
                target_count=len(succeeded),
                reason_code=AUTO_RESEND_REASON_CODE,
                result_code="ok" if not result["refused"]
                else "partial")
            result["audit"] = self._report_audit_summary(now)
            backlog = self.backlog_count(now)
            result["backlog_after"] = backlog
            if self._reporter is not None:
                self._reporter.observe(
                    "dead_letter_backlog", backlog > 0,
                    "dead_letter_backlog", now)
        return result

    def auto_resend_status(self) -> dict:
        return self._store.auto_resend_summary()

    def audit_log(self, limit: int = 100) -> list[dict]:
        return self._store.audit_log(limit)

    def verify_audit(self, now: float, *, report: bool = True) -> dict:
        """監査連鎖を検証し、要約をCore報告へ預ける（第275波）。

        改竄検知時も要約（verify_code=tamper_detected）を預ける
        ため、運用者・日次運用がverifyを回せば検知結果自体が
        Core台帳へ残る。実送信は既存ack flushが行い、本経路は
        預けるだけである。
        """
        result = self._store.verify_audit()
        if report:
            self._enqueue_audit_summary(result, now)
        return result

    def audit_summary(self) -> dict:
        return self._store.audit_summary()

    def _report_audit_summary(self, now: float) -> dict:
        result = self._store.verify_audit()
        self._enqueue_audit_summary(result, now)
        return {name: result[name] for name in (
            "audit_count", "chained_count", "legacy_count",
            "head_hash", "verify_code")}

    def _enqueue_audit_summary(self, result: dict, now: float) -> None:
        enqueue = getattr(self._ack_outbox,
                          "enqueue_dead_letter_audit", None)
        if enqueue is None:
            self.audit_report_failures += 1
            return
        try:
            enqueue({name: result[name] for name in (
                "audit_count", "chained_count", "legacy_count",
                "head_hash", "verify_code")}, float(now))
        except Exception:
            self.audit_report_failures += 1
            return
        self.audit_reports_enqueued += 1
