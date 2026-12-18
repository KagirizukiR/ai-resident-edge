"""integration.notes: 要約・ノート定期生成の接続点（配布対象）。

責務: 生成種別ごとの頻度上限判定、Edge記憶からの文脈抽出、
ゲートウェイ経由生成、署名検証・guard再検証・egress配送、Edge記録
までを1手順として持つ。生成そのもの（振り分け・文脈予算の最終門・
出力検証）はゲートウェイ側、送信はegress、記憶の正本は
edge.memoryである。依存は shared.wire の配線契約だけであり、
サーバ側実装はimportしない。

頻度上限（契約条件草案・テンプレートと一致）:
- ノート（LONG_NOTE）: 1日1回まで
- 要約（SUMMARY）: 週2回まで（最小間隔3.5日で間隔も空ける）
上限は配送成功（delivered）で数える。沈黙・拒否・失敗は上限を
消費しない代わりに、再試行クールダウンで連打を防ぐ。

冪等: request_idは「種別・チャンネル・期間スロット・試行番号」で
決定的に作る。記録前に落ちて再試行しても同じrequest_idになり、
Core側冪等記録が再生成・二重配送を防ぐ。
"""
from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Callable

from edge.contracts import Candidate, verify_signature
from edge.shadow_quality import DecisionSignals
from edge.contracts import Instruction as EdgeInstruction
from shared.storage import connect, migrate
from shared.wire import (GatewayError, GenerationKind,
                         PinnedFactsBudgetExceededError, Signals)

from .adapter import gateway_error_reason, normalize_reason

DAY = 86400.0

# kind -> (期間内の最大配送回数, 期間秒)
DEFAULT_FREQUENCY_LIMITS: dict[GenerationKind, tuple[int, float]] = {
    GenerationKind.LONG_NOTE: (1, DAY),
    GenerationKind.SUMMARY: (2, 7 * DAY),
}

# 種別ごとに文脈へ含める鮮度階層。ノートは当日中心、要約は直近週まで。
_CONTEXT_TIERS: dict[GenerationKind, tuple[str, ...]] = {
    GenerationKind.LONG_NOTE: ("immediate", "today"),
    GenerationKind.SUMMARY: ("immediate", "today", "recent_7d"),
}

_DELIVERY_ACTION = {
    GenerationKind.LONG_NOTE: "note",
    GenerationKind.SUMMARY: "post",
}

# 種別ごとの文脈切り詰め上限（文字数、クライアント側の事前整形）。
# 文脈予算の最終門はゲートウェイ側の計測であり、ここは送信量を
# 抑えるための上限にすぎない。契約で変わる場合は注入で上書きする。
DEFAULT_CONTEXT_CHAR_LIMITS: dict[GenerationKind, int] = {
    GenerationKind.LONG_NOTE: 32_400,
    GenerationKind.SUMMARY: 16_200,
}


@dataclass(frozen=True)
class PeriodicResult:
    status: str  # delivered|silence|defer|rejected|skipped_frequency|
    #              skipped_cooldown|skipped_no_context|skipped_guard|
    #              core_unavailable
    kind: str
    channel_id: str
    reason: str = ""
    request_id: str = ""


class PeriodicGenerator:
    """要約・ノートの定期生成。タイマーは持たず、tick(now)で回す。"""

    def __init__(self, *, memory, guard, egress, core,
                 verify_public_key: bytes | str, tenant_id: str,
                 token: str,
                 channels: dict[GenerationKind, str] | None = None,
                 frequency_limits: dict[GenerationKind, tuple[int, float]]
                 | None = None,
                 retry_cooldown_seconds: float = 3600.0,
                 context_char_limits: dict[GenerationKind, int]
                 | None = None,
                 ack_sink=None,
                 budget_alert_sink=None,
                 decision_report_sink=None,
                 quality_sink=None,
                 escalation_reporter=None,
                 activity_store=None,
                 consent_checker: Callable[[str, float], bool]
                 | None = None,
                 self_author_id: str = "self",
                 db_path: str = ":memory:") -> None:
        self._memory = memory
        self._guard = guard
        self._egress = egress
        self._core = core
        self._verify_public_key = verify_public_key
        self._tenant_id = tenant_id
        self._token = token
        self._channels = dict(channels or {})
        self._limits = dict(frequency_limits or DEFAULT_FREQUENCY_LIMITS)
        self._cooldown = float(retry_cooldown_seconds)
        self._context_char_limits = dict(
            context_char_limits or DEFAULT_CONTEXT_CHAR_LIMITS)
        self._ack_sink = ack_sink
        self._budget_alert_sink = budget_alert_sink
        # 影武者判断報告（ack outbox.enqueue_shadow_decision）。
        # Core判断へ到達した定期生成だけを summary/long_note の
        # 起動条件として報告する。skipped_*（頻度・クールダウン・
        # 素材なし・guard事前停止）はtickごとの未試行であり判断
        # として数えない。預け入れ失敗で生成・配送は止めない。
        self._decision_report_sink = decision_report_sink
        self.shadow_decision_report_failures = 0
        # 影武者品質verdictの機械分類器入口（第254波、任意）。
        # adapter側と同じ母集団契約で、定期生成の最終判断も
        # verdict化する（would_post件数の一致を保つ）。
        self._quality_sink = quality_sink
        self.shadow_quality_failures = 0
        self._quality_pending: dict[str, tuple[str, int, int]] = {}
        # Edge側事象escalation報告（第273波、任意）。定期生成の
        # core_unavailable 発生と固定事実予算超過を報告する。
        self._escalation_reporter = escalation_reporter
        # 頻度上限投稿時刻の計上マーク正本（任意）。接続時は配送前に
        # pendingを残し、配送直後落下でもoutbox照合で投稿時刻を
        # 1回だけ補正する。未接続でもguard sink配線済みなら投稿時刻
        # 自体は永続化される。
        self._activity_store = activity_store
        # 同意判定の注入点（channel_id, now -> bool）。未注入時は
        # テキスト経路の既存契約（adapter._consent_ok: 同意記録の
        # 照会が要るのは音声文字起こし候補だけ）どおり同意済みと
        # する。注入された判定が False・例外なら fail-closed で
        # guard の consent_missing として閉じる。
        self._consent_checker = consent_checker
        self._self_author_id = self_author_id
        self._lock = threading.Lock()
        self._conn = connect(db_path)
        with self._lock:
            migrate(self._conn, [(1, [
                "CREATE TABLE IF NOT EXISTS periodic_generation ("
                " request_id TEXT PRIMARY KEY,"
                " kind TEXT NOT NULL,"
                " channel_id TEXT NOT NULL,"
                " status TEXT NOT NULL,"
                " attempted_at REAL NOT NULL)",
                "CREATE INDEX IF NOT EXISTS idx_periodic_kind_channel"
                " ON periodic_generation(kind, channel_id, attempted_at)",
            ])], namespace="integration.notes")
        self._reconcile_periodic_marks()

    def _reconcile_periodic_marks(self) -> None:
        """定期生成分の未計上配送をoutbox照合で補正する（起動時）。"""
        if self._activity_store is None:
            return
        try:
            marks, _corrupt = \
                self._activity_store.pending_delivery_counts()
        except Exception:
            return
        for mark in marks:
            if mark.scope != "periodic":
                continue
            ack = self._egress.status(mark.idempotency_key)
            if ack is None or ack.status in ("rejected", "dead_letter"):
                try:
                    self._activity_store.discard_delivery_count(
                        mark.idempotency_key)
                except Exception:
                    pass
            elif ack.status == "delivered":
                try:
                    self._activity_store.reconcile_delivery_count(
                        mark.idempotency_key,
                        ack.delivered_at or mark.posted_at,
                        ack.delivered_at or mark.posted_at)
                    self._guard.add_post_time(
                        mark.channel_id, mark.posted_at,
                        mark.idempotency_key)
                except Exception:
                    pass

    # -- 頻度判定 ---------------------------------------------------------
    def _history(self, kind: GenerationKind,
                 channel_id: str) -> list[tuple[str, float]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT status, attempted_at FROM periodic_generation"
                " WHERE kind = ? AND channel_id = ?"
                " ORDER BY attempted_at",
                (kind.value, channel_id)).fetchall()
        return [(str(s), float(at)) for s, at in rows]

    def due_reason(self, kind: GenerationKind, channel_id: str,
                   now: float) -> str:
        """生成してよければ""、止める理由があればそのコードを返す。"""
        limit, window = self._limits[kind]
        history = self._history(kind, channel_id)
        delivered = [at for status, at in history if status == "delivered"]
        in_window = [at for at in delivered if now - at < window]
        if len(in_window) >= limit:
            return "frequency_limit"
        if delivered and now - delivered[-1] < window / limit:
            return "frequency_limit"  # 最小間隔（要約は3.5日）
        attempts = [at for _, at in history]
        if attempts and now - attempts[-1] < self._cooldown \
                and (not delivered or attempts[-1] > delivered[-1]):
            return "retry_cooldown"
        return ""

    def delivered_count(self, kind: GenerationKind, channel_id: str,
                        now: float) -> int:
        _, window = self._limits[kind]
        return sum(1 for status, at in self._history(kind, channel_id)
                   if status == "delivered" and now - at < window)

    # -- 文脈 -------------------------------------------------------------
    def _context_text(self, kind: GenerationKind, channel_id: str,
                      now: float) -> str:
        probe = Candidate(event_id="periodic-probe",
                          channel_id=channel_id,
                          author_id=self._self_author_id,
                          kind="message", text="", created_at=now)
        packet = self._memory.context_for(probe, now)
        tiers = _CONTEXT_TIERS.get(kind, ("immediate", "today"))
        # 固定事実は種別ごとの鮮度階層フィルタの外で常時全件入れる。
        lines = [f"[{item.tier}] {item.author_id}: {item.text}"
                 for item in packet.items
                 if item.tier in tiers or item.tier.startswith("pinned")]
        # 送信量を抑えるよう、固定事実でない古い行から落とす。
        # 固定事実だけが残って上限を超える場合は落とさず送り、
        # 文脈予算の最終門（ゲートウェイ側）が生成を閉じる。
        max_chars = self._context_char_limits.get(kind, 16_200)
        while sum(len(line) + 1 for line in lines) > max_chars:
            droppable = next(
                (i for i, line in enumerate(lines)
                 if not line.startswith("[pinned")), None)
            if droppable is None:
                break
            lines.pop(droppable)
        return "\n".join(lines)

    def _consent_ok(self, channel_id: str, now: float) -> bool:
        if self._consent_checker is None:
            return True
        try:
            return bool(self._consent_checker(channel_id, now))
        except Exception:
            return False  # 判定不能は同意なしとして閉じる

    def _report_decision(self, result: PeriodicResult,
                         now: float) -> PeriodicResult:
        self._record_quality(result, now)
        if self._decision_report_sink is None or not result.request_id:
            return result
        if result.status.startswith("skipped"):
            return result
        try:
            self._decision_report_sink(result.request_id, {
                "kind": result.kind,
                "status": result.status,
                "reason_code": normalize_reason(result.reason),
                "event_at": float(now),
                "detected_at": float(now),
                "guard_passed": result.status != "rejected",
            }, float(now))
        except Exception:
            self.shadow_decision_report_failures += 1
        return result

    def _record_quality(self, result: PeriodicResult,
                        now: float) -> None:
        """定期生成の最終判断verdictを機械分類器入口へ渡す。"""
        if self._quality_sink is None or not result.request_id:
            return
        if result.status.startswith("skipped") \
                or result.status == "core_unavailable":
            self._quality_pending.pop(result.request_id, None)
            return
        text, immediate, today = self._quality_pending.pop(
            result.request_id, ("", 0, 0))
        try:
            outcome = self._quality_sink.record(DecisionSignals(
                verdict_id=result.request_id,
                status=result.status,
                reason=normalize_reason(result.reason),
                candidate_kind=result.kind,
                guard_passed=result.status != "rejected",
                text=text,
                context_immediate_items=immediate,
                context_today_items=today,
                event_at=float(now), decided_at=float(now)))
            if not outcome.get("ok"):
                self.shadow_quality_failures += 1
        except Exception:
            self.shadow_quality_failures += 1

    def _observe_escalation(self, kind: str, active: bool,
                            reason_code: str, now: float) -> None:
        reporter = self._escalation_reporter
        if reporter is None:
            return
        try:
            reporter.observe(kind, active, reason_code, now)
        except Exception:
            pass  # 報告失敗で生成・配送の閉じ方を変えない

    # -- 生成1回 ------------------------------------------------------------
    def generate_once(self, kind: GenerationKind, channel_id: str,
                      now: float) -> PeriodicResult:
        if kind not in self._limits:
            raise ValueError(f"periodic generation not configured: {kind}")
        reason = self.due_reason(kind, channel_id, now)
        if reason == "frequency_limit":
            return PeriodicResult("skipped_frequency", kind.value,
                                  channel_id, reason)
        if reason == "retry_cooldown":
            return PeriodicResult("skipped_cooldown", kind.value,
                                  channel_id, reason)

        # 生成前にguard事前判定（kill switch・チャンネル許可・
        # 頻度上限・連続制限）と同意判定を通す。止まっている間は
        # Coreへ生成を依頼せず、生成上限も試行記録も消費しない
        # （decide未成立のためnackも不要）。生成中に状態が変わった
        # 場合は配送直前のguard再検証が従来どおり閉じてnackを返す。
        consent_ok = self._consent_ok(channel_id, now)
        if not consent_ok:
            return PeriodicResult("skipped_guard", kind.value,
                                  channel_id, "consent_missing")
        probe = Candidate(event_id="periodic-probe",
                          channel_id=channel_id,
                          author_id=self._self_author_id,
                          kind="message", text="", created_at=now)
        precheck = self._guard.precheck(probe, now)
        if not precheck.allowed:
            return PeriodicResult("skipped_guard", kind.value,
                                  channel_id, precheck.reason)

        context = self._context_text(kind, channel_id, now)
        if not context.strip():
            # 素材が無い日は生成しない。上限も試行記録も消費しない。
            return PeriodicResult("skipped_no_context", kind.value,
                                  channel_id, "no_context")

        request_id = self._request_id(kind, channel_id, now)
        if self._quality_sink is not None:
            lines = context.splitlines()
            self._quality_pending[request_id] = (
                "", sum(1 for line in lines
                        if line.startswith("[immediate]")),
                sum(1 for line in lines
                    if line.startswith("[today]")))
        try:
            instruction = self._core.handle_decide(
                tenant_id=self._tenant_id, token=self._token,
                request_id=request_id, kind=kind, context=context,
                signals=Signals(importance=1.0),
                destination=channel_id, now=now, reply_to=None,
                delivery_action=_DELIVERY_ACTION[kind])
        except GatewayError as exc:
            if isinstance(exc, PinnedFactsBudgetExceededError):
                self._observe_escalation(
                    "pinned_budget_exceeded", True,
                    "pinned_facts_budget_exceeded", now)
            if self._budget_alert_sink is not None and isinstance(
                    exc, PinnedFactsBudgetExceededError):
                try:
                    self._budget_alert_sink(
                        {**exc.alert_metadata(), "at": now})
                except Exception:
                    pass  # 通知失敗で拒否の閉じ方を変えない
            self._record(request_id, kind, channel_id, "rejected", now)
            return self._report_decision(PeriodicResult(
                "rejected", kind.value, channel_id,
                gateway_error_reason(exc), request_id), now)
        except Exception as exc:  # 通信失敗相当。次回クールダウン後に再試行
            self._observe_escalation(
                "core_unavailable", True, "core_unavailable", now)
            self._record(request_id, kind, channel_id,
                         "core_unavailable", now)
            return self._report_decision(PeriodicResult(
                "core_unavailable", kind.value, channel_id,
                "core_unavailable", request_id), now)

        # 生成が成立したため固定事実予算超過は解消として報告する。
        self._observe_escalation(
            "pinned_budget_exceeded", False, "recovered", now)
        if self._quality_sink is not None \
                and request_id in self._quality_pending:
            _, immediate, today = self._quality_pending[request_id]
            self._quality_pending[request_id] = (
                instruction.text, immediate, today)
        edge_instruction = EdgeInstruction(
            instruction_id=instruction.instruction_id,
            idempotency_key=instruction.idempotency_key,
            action=instruction.delivery_action,
            channel_id=instruction.destination,
            text=instruction.text,
            expires_at=instruction.expires_at,
            reply_to=instruction.reply_to,
            tenant_id=instruction.tenant_id,
            core_action=instruction.action.value,
            model=instruction.model,
            estimated_yen=instruction.estimated_yen,
            signature=instruction.signature)
        # decide成立後はCore側に冪等記録が残るため、配送直前で
        # 止めた場合もnackを返し、配送結果不明の滞留を作らない。
        if not verify_signature(edge_instruction, self._verify_public_key):
            if self._ack_sink is not None:
                self._ack_sink(request_id, False,
                               "rejected:core_bad_signature", 0, now)
            self._record(request_id, kind, channel_id, "rejected", now)
            return self._report_decision(PeriodicResult(
                "rejected", kind.value, channel_id,
                "core_bad_signature", request_id), now)
        # 同意は配送直前にも再照会する（生成中の撤回を捕まえる）。
        verdict = self._guard.verify(
            edge_instruction, now,
            consent_ok=self._consent_ok(channel_id, now))
        if not verdict.allowed:
            if self._ack_sink is not None:
                self._ack_sink(request_id, False,
                               f"rejected:{verdict.reason}", 0, now)
            self._record(request_id, kind, channel_id, "rejected", now)
            return self._report_decision(PeriodicResult(
                "rejected", kind.value, channel_id,
                normalize_reason(verdict.reason,
                                 fallback="gateway_rejected"),
                request_id), now)

        # 配送前に計上マークを残す（接続時のみ）。残せない配送は
        # 頻度上限へ数え漏らすため、配送せず閉じてnackを返す。
        if self._activity_store is not None \
                and edge_instruction.action != "silence":
            try:
                self._activity_store.begin_delivery_count(
                    edge_instruction.idempotency_key, channel_id,
                    "periodic", now, now, now)
            except Exception:
                if self._ack_sink is not None:
                    self._ack_sink(
                        request_id, False,
                        "rejected:activity_state_save_failed", 0, now)
                self._record(request_id, kind, channel_id,
                             "rejected", now)
                return self._report_decision(PeriodicResult(
                    "rejected", kind.value, channel_id,
                    "activity_state_save_failed", request_id), now)
        ack = self._egress.deliver(edge_instruction, now)
        if self._ack_sink is not None:
            self._ack_sink(request_id, ack.ok, ack.status,
                           ack.attempts, now)
        if instruction.action.value in ("silence", "defer"):
            status = instruction.action.value
            if self._activity_store is not None:
                try:
                    self._activity_store.discard_delivery_count(
                        edge_instruction.idempotency_key)
                except Exception:
                    pass
        elif ack.ok and ack.status in ("delivered", "duplicate"):
            status = "delivered"
            if ack.status == "delivered":
                self._guard.note_posted(
                    channel_id, now,
                    delivery_key=edge_instruction.idempotency_key)
                if self._activity_store is not None:
                    try:
                        self._activity_store.\
                            complete_periodic_delivery_count(
                                edge_instruction.idempotency_key,
                                channel_id, now, now)
                    except Exception:
                        pass  # pendingが残り起動時照合で補正される
                self._memory.record(channel_id, self._self_author_id,
                                    edge_instruction.text, now)
            elif self._activity_store is not None:
                self._reconcile_periodic_marks()
        else:
            status = "rejected"
            if self._activity_store is not None \
                    and ack.status in ("rejected", "dead_letter"):
                try:
                    self._activity_store.discard_delivery_count(
                        edge_instruction.idempotency_key)
                except Exception:
                    pass
        self._record(request_id, kind, channel_id, status, now)
        core_reason = normalize_reason(
            getattr(instruction, "decision_reason", ""))
        if status in ("silence", "defer"):
            reason = core_reason or normalize_reason(
                ack.detail, fallback="silence_no_post"
                if status == "silence" else "core_unavailable")
        elif status == "rejected":
            reason = normalize_reason(
                ack.detail, fallback="delivery_failed")
        else:
            reason = core_reason
        return self._report_decision(PeriodicResult(
            status, kind.value, channel_id, reason, request_id), now)

    def tick(self, now: float) -> list[PeriodicResult]:
        """設定済みチャンネル分を1回ずつ判定・生成する。常駐ワーカー用。"""
        return [self.generate_once(kind, channel_id, now)
                for kind, channel_id in sorted(
                    self._channels.items(), key=lambda kv: kv[0].value)]

    @property
    def channels(self) -> dict[GenerationKind, str]:
        return dict(self._channels)

    def status(self, now: float) -> dict:
        """種別ごとの宛先・期間内配送数・次回判定（本文なし）。"""
        kinds = {}
        for kind, channel_id in sorted(
                self._channels.items(), key=lambda kv: kv[0].value):
            kinds[kind.value] = {
                "channel_id": channel_id,
                "delivered_in_window":
                    self.delivered_count(kind, channel_id, now),
                "due_reason": self.due_reason(kind, channel_id, now),
            }
        return {"kinds": kinds}

    # -- 内部 ---------------------------------------------------------------
    def _request_id(self, kind: GenerationKind, channel_id: str,
                    now: float) -> str:
        limit, window = self._limits[kind]
        slot = int(now // (window / limit))
        attempts_in_slot = sum(
            1 for _, at in self._history(kind, channel_id)
            if int(at // (window / limit)) == slot)
        return (f"periodic:{kind.value}:{channel_id}:{slot}"
                f":{attempts_in_slot}")

    def _record(self, request_id: str, kind: GenerationKind,
                channel_id: str, status: str, now: float) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO periodic_generation"
                "(request_id, kind, channel_id, status, attempted_at)"
                " VALUES (?, ?, ?, ?, ?)",
                (request_id, kind.value, channel_id, status, float(now)))
            self._conn.commit()

    def history(self, kind: GenerationKind,
                channel_id: str) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT request_id, status, attempted_at"
                " FROM periodic_generation"
                " WHERE kind = ? AND channel_id = ? ORDER BY attempted_at",
                (kind.value, channel_id)).fetchall()
        return [{"request_id": r[0], "status": r[1],
                 "attempted_at": float(r[2])} for r in rows]

    def close(self) -> None:
        with self._lock:
            self._conn.close()
