"""Edge雛形とゲートウェイを接続する統合アダプタ（配布対象）。

依存は edge/ と shared.wire の配線契約だけであり、サーバ側実装は
importしない。ゲートウェイへの到達は注入されたクライアント
（client.http_client 等）の向こう側にある。変換点は次の3つである。

1. 文脈: EdgeのContextPacket（鮮度階層付き項目）を、Coreが受ける
   最小文脈文字列へ畳む。候補本文も文脈の一部として渡す。
2. 信号: Edge候補の種別・優先度を、CoreのSignals（数値・真偽のみ）へ写す。
3. 指示と署名: CoreのInstructionをEdgeのInstructionへ写す。
   署名方式は shared.signing の共通正規化表現で統一されており、
   Coreが付けた署名をそのまま引き継ぐ。アダプタは署名を付け直さない。
   配送行動（post/reply/note）と返信先は、Core要求時に渡して
   署名対象へ含めるため、変換で未署名の字段が生まれない。

署名について: Edge側で verify_signature によりCore署名を直接検証し、
合格した場合だけguard再検証とegressへ進む。egressでも再検証する。

Core停止時: 投稿は一切行わず、候補を上限付きpendingへ退避する。
再試行は retry_pending(now) を外部ワーカーが時刻駆動で回す形にし、
backoff・試行上限・dead letterで暴走を防ぐ。ackは ack_sink 経由で
ack outboxへ渡し、ワーカーがCoreへ実返却する（integration.worker）。
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Callable, Protocol

from edge.activity_state import ActivityStateStore
from edge.candidate import CandidateExtractor
from edge.consent import ConsentStore
from edge.contracts import Ack, Candidate, ContextPacket
from edge.contracts import Instruction as EdgeInstruction
from edge.contracts import verify_signature
from edge.egress import Egress
from edge.guard import Guard
from edge.memory import (MEMORY_KIND_TEXT, MEMORY_KIND_VOICE_TRANSCRIPT,
                         MemoryStore)
from edge.shadow_quality import DecisionSignals
from shared.wire import (Action, GatewayError, GenerationKind,
                         PinnedFactsBudgetExceededError,
                         SHADOW_REASON_CODES, Signals)
from shared.wire import WireInstruction as CoreInstruction


class GatewayClient(Protocol):
    """ゲートウェイ到達面。HTTPクライアントがこの顔を持つ。

    同一プロセス検証ではサーバ側オブジェクトも同じ顔を持つため
    そのまま注入できるが、アダプタ自身はサーバ側をimportしない。
    """

    def handle_decide(self, *, tenant_id: str, token: str,
                      request_id: str, kind: GenerationKind, context: str,
                      signals: Signals, destination: str,
                      now: float | None = None,
                      reply_to: str | None = None,
                      delivery_action: str = "post") -> CoreInstruction: ...

VOICE_CONSENT_SCOPE = "voice_transcription"


class CoreUnavailable(Exception):
    """Coreへ到達できない（停止・通信失敗）ことを表す。"""


@dataclass(frozen=True)
class Prepared:
    """Edge側の事前判定を通り、Core要求の準備ができた候補。"""

    candidate: Candidate
    context: ContextPacket
    consent_ok: bool
    # 前回活動（人間の発言／自分の配送）からこの候補までの間隔（時間）。
    # prepare時点で確定させ、pending再試行でも同じ値を1回だけ使う
    # （再試行のたびに間隔を再計測して回復を二重計上しない）。
    hours_since_activity: float = 0.0
    # 候補の活動時刻（イベント時刻系）と検知時刻。配送を活動として
    # 記録する際、処理遅延をイベント時刻系へ写して次候補との間隔を
    # 同じ時刻系で測る。
    activity_at: float = 0.0
    prepared_at: float = 0.0


@dataclass(frozen=True)
class Result:
    """1イベント処理の結果。ackはegress配送結果（未配送時はNone）。

    reason は機械判定の理由コード（shared.wire.SHADOW_REASON_CODES
    の語彙）。自由意志・沈黙一次判定の理由はCore指示の
    decision_reason から引き継ぎ、guard・同意・配送の理由は
    Edge側の判定コードを使う。本文は含まない。
    candidate_kind / event_id / event_at / guard_passed は影武者
    判断報告（ack outbox経由でCore台帳へ）のメタデータである。
    """

    status: str  # delivered|silence|defer|rejected|core_unavailable|duplicate|ignored
    reason: str = ""
    ack: Ack | None = None
    edge_instruction: EdgeInstruction | None = None
    core_action: str = ""
    candidate_kind: str = ""
    event_id: str = ""
    event_at: float = 0.0
    detected_at: float = 0.0
    guard_passed: bool = False


# GatewayError型名 -> 理由コード。例外の自由文は台帳へ持ち込まない。
_GATEWAY_ERROR_REASONS = {
    "QuotaExceededError": "quota_exceeded",
    "FreeTierExhaustedError": "free_tier_exhausted",
    "AuthenticationError": "authentication_failed",
    "ContractInactiveError": "contract_inactive",
    "EmergencyStopError": "emergency_stopped",
    "ContextBudgetExceededError": "context_budget_exceeded",
    "PinnedFactsBudgetExceededError":
        "pinned_facts_budget_exceeded",
    "OutputValidationError": "output_validation_failed",
}


def gateway_error_reason(exc: Exception) -> str:
    return _GATEWAY_ERROR_REASONS.get(
        type(exc).__name__, "gateway_rejected")


def normalize_reason(reason: str, *, fallback: str = "") -> str:
    """語彙内の理由コードだけを通し、それ以外はfallbackへ倒す。"""
    code = str(reason or "")
    return code if code in SHADOW_REASON_CODES else fallback


@dataclass
class _AckRecord:
    """Coreへ返すackの控え。メタデータのみで本文を持たない。"""

    request_id: str
    ok: bool
    status: str
    attempts: int = 0


@dataclass
class _PendingEntry:
    prepared: Prepared
    attempts: int = 0
    next_attempt_at: float = 0.0


# ackをack outboxへ渡す受け口。(request_id, ok, status, attempts, now)
AckSink = Callable[[str, bool, str, int, float], None]

# 活動状態の復元・破損・欠落・保存失敗を運用ログへ出す受け口。
# メタデータ dict だけを渡す（本文なし）。
ActivityLog = Callable[[dict], None]

# 復元した最終活動時刻が候補時刻よりこれ以上未来なら時計異常・
# 破損として捨てる（発言時刻の許容幅と同値）。捨てた空白は
# 回復として捏造せず、初期値（間隔0）へ倒してログへ明示する。
FUTURE_ACTIVITY_TOLERANCE_SECONDS = 300.0


class IntegrationAdapter:
    """イベント入力からackまでを1周させる接続役。

    Edge各モジュールとゲートウェイクライアントは注入される。アダプタ自身が持つ
    stateは、連続投稿数の写し、Core停止時のpending、ack控えだけである。
    """

    def __init__(
        self,
        *,
        extractor: CandidateExtractor,
        memory: MemoryStore,
        consent: ConsentStore,
        guard: Guard,
        egress: Egress,
        core: GatewayClient | None,
        verify_public_key: bytes | str,
        tenant_id: str,
        token: str,
        self_author_id: str = "self",
        max_pending: int = 100,
        ack_sink: AckSink | None = None,
        pending_max_attempts: int = 5,
        pending_backoff_base_seconds: float = 30.0,
        budget_alert_sink=None,
        activity_store: ActivityStateStore | None = None,
        activity_log: ActivityLog | None = None,
        decision_report_sink=None,
        quality_sink=None,
        escalation_reporter=None,
        dead_letter_store=None,
    ) -> None:
        self._extractor = extractor
        self._memory = memory
        self._consent = consent
        self._guard = guard
        self._egress = egress
        self._core = core
        self._verify_public_key = verify_public_key
        self._tenant_id = tenant_id
        self._token = token
        self._self_author_id = self_author_id
        self._max_pending = max_pending
        self._ack_sink = ack_sink
        self._pending_max_attempts = pending_max_attempts
        self._pending_backoff_base = pending_backoff_base_seconds
        # 固定事実の予算超過で生成が閉じた時の運用通知受け口。
        # メタデータ dict だけを渡す（本文なし）。未配線なら通知なしで
        # 従来どおり rejected として閉じる。実配送は注入先（ops側）。
        self._budget_alert_sink = budget_alert_sink
        # 影武者判断報告の受け口（ack outbox.enqueue_shadow_decision）。
        # 最終判断ごとにメタデータだけを預け、記録可否はCore側の
        # 単一設定が決める。預け入れ失敗で判断・配送は止めず、
        # 件数で可視化する（budget_alert_sinkと同じ既存契約）。
        self._decision_report_sink = decision_report_sink
        self.shadow_decision_report_failures = 0
        # 影武者品質verdictの機械分類器入口（第254波、任意）。
        # 最終判断ごとに信号（本文は分類入力のみ・保存しない）を
        # edge.shadow_quality.VerdictSinkWriter へ渡す。未注入時は
        # verdictを生成しない。失敗で判断・配送は止めず件数で
        # 可視化し、欠落は日次集計側の不一致として落ちる。
        self._quality_sink = quality_sink
        self.shadow_quality_failures = 0
        # 判断確定時に文脈階層の有無を渡すための件数写し
        # （event_id -> (immediate件数, today件数)。本文は持たない）。
        self._quality_context_counts: dict[str, tuple[int, int]] = {}
        # Edge側事象escalation報告（第273波、任意）。
        # core_unavailable の発生と固定事実予算超過を状態遷移で
        # 報告する。解消の判定は PendingWorker（pending空＋ack
        # 到達実証）と、予算超過後の生成成功が担う。
        self._escalation_reporter = escalation_reporter
        self._consecutive: dict[str, int] = {}
        # チャンネルごとの最終活動時刻（人間の発言・自分の配送）。
        # hours_since_activity の実測元であり、本文は持たない。
        # activity_store接続時はSQLiteへ永続化し、再起動後に
        # adapterの写しとguardの連続数・頻度上限投稿時刻列を同じ値で
        # 復元する。配送直後・保存前に落ちた分はegress outboxとの
        # 照合で起動時に1回だけ補正する。
        self._last_activity_at: dict[str, float] = {}
        self._activity_store = activity_store
        self._activity_log = activity_log
        if activity_store is not None:
            self._restore_activity_state()
        self._pending: list[_PendingEntry] = []
        self._pending_ids: set[str] = set()
        # pending dead letter墓標（第274波）。store注入時はDBへ
        # 永続化し、再起動後・整理CLIからも破棄できる。未注入時は
        # 従来どおりメモリ保持（テスト・検証用）。
        self._dead_letter_store = dead_letter_store
        self._pending_dead: list[dict] = []
        self._ack_log: list[_AckRecord] = []

    # -- 活動状態の永続化 -------------------------------------------------
    def _log_activity(self, payload: dict) -> None:
        if self._activity_log is not None:
            try:
                self._activity_log(payload)
            except Exception:
                pass  # ログ失敗で処理の閉じ方を変えない

    def _restore_activity_state(self) -> None:
        """保存済み活動時刻・連続数・投稿時刻列を復元し照合する。

        破損・欠落・読込失敗は初期値（活動なし・連続0・投稿時刻なし）
        へ倒し、理由コードだけをログへ明示する（実値は出さない）。
        復元後に配送計上マークとegress outboxを照合し、配送直後・
        保存前に落ちた分を1回だけ補正する。
        """
        assert self._activity_store is not None
        # guardの投稿時刻永続化を配線する（定期生成も同じguardを
        # 使うため、その投稿時刻も同じ正本へ入る）。
        if not self._guard.has_post_time_sink:
            self._guard.set_post_time_sinks(
                self._activity_store.append_post_time,
                self._activity_store.prune_post_times,
                self._log_activity)
        states: dict = {}
        corrupt: list = []
        try:
            states, corrupt = self._activity_store.load()
        except Exception as error:  # 読めないDBでも初期値で起動する
            self._log_activity({
                "event": "edge.activity_state.load_failed",
                "reason": type(error).__name__,
                "fallback": "initial_values"})
        for reason in corrupt:
            self._log_activity({
                "event": "edge.activity_state.corrupt",
                "reason": reason, "fallback": "initial_values"})
        for channel_id, state in states.items():
            self._last_activity_at[channel_id] = state.last_activity_at
            self._consecutive[channel_id] = state.consecutive_posts
        # guard側の連続制限も同じ値で戻す（写しの分岐を作らない）。
        self._guard.restore_consecutive(dict(self._consecutive))

        post_times: dict = {}
        try:
            post_times, post_corrupt = \
                self._activity_store.load_post_times()
        except Exception as error:
            self._log_activity({
                "event": "edge.post_times.load_failed",
                "reason": type(error).__name__,
                "fallback": "initial_values"})
            post_corrupt = []
        for reason in post_corrupt:
            self._log_activity({
                "event": "edge.post_times.corrupt",
                "reason": reason, "fallback": "initial_values"})
        if post_times:
            self._guard.restore_post_times(post_times)

        if not states and not corrupt and not post_times \
                and not post_corrupt:
            self._log_activity({
                "event": "edge.activity_state.missing",
                "fallback": "initial_values"})
        if states or post_times:
            channels = {}
            for channel_id in sorted(
                    set(states) | set(post_times)):
                entry: dict = {}
                if channel_id in states:
                    entry["last_activity_at"] = \
                        states[channel_id].last_activity_at
                    entry["consecutive_posts"] = \
                        states[channel_id].consecutive_posts
                entry["post_time_count"] = len(
                    post_times.get(channel_id, []))
                channels[channel_id] = entry
            self._log_activity({
                "event": "edge.activity_state.restored",
                "channels": channels})
        # 配送直後・保存前に落ちた分をoutbox照合で補正する。
        # 失敗しても起動は止めない（prepare/deliverで再試行し、
        # 補正できるまで新しい活動遷移を閉じる）。
        self._reconcile_pending_deliveries(None)

    def _reconcile_pending_deliveries(
            self, now: float | None) -> bool:
        """計上マークとegress outboxを照合し未計上配送を補正する。

        outboxがdeliveredのpendingだけを1回だけ計上する。未配送
        （記録なし・拒否・dead letter）は機械的に捨て、pending/
        retryは配送確定まで残す。補正に失敗したら False を返し、
        呼び出し側が新しい活動遷移を閉じる（順序の入れ替わりで
        二重計上・リセット上書きを作らないため）。
        """
        if self._activity_store is None:
            return True
        try:
            marks, corrupt = \
                self._activity_store.pending_delivery_counts()
        except Exception as error:
            self._log_activity({
                "event": "edge.activity_state.reconcile_failed",
                "reason": type(error).__name__})
            return False
        for reason in corrupt:
            self._log_activity({
                "event": "edge.activity_state.corrupt",
                "reason": reason, "fallback": "initial_values"})
        ok = True
        for mark in marks:
            ack = self._egress.status(mark.idempotency_key)
            if ack is None or ack.status in (
                    "rejected", "dead_letter"):
                try:
                    self._activity_store.discard_delivery_count(
                        mark.idempotency_key)
                except Exception as error:
                    self._log_activity({
                        "event":
                            "edge.activity_state.reconcile_failed",
                        "channel_id": mark.channel_id,
                        "reason": type(error).__name__})
                    ok = False
                    continue
                self._log_activity({
                    "event": "edge.activity_state.reconcile_discarded",
                    "channel_id": mark.channel_id,
                    "scope": mark.scope,
                    "reason": "no_outbox_record" if ack is None
                    else f"outbox_{ack.status}"})
                continue
            if ack.status != "delivered":
                continue  # pending/retry: 配送確定まで残す
            delivered_at = ack.delivered_at or mark.posted_at
            try:
                result = self._activity_store.reconcile_delivery_count(
                    mark.idempotency_key, delivered_at,
                    now if now and now > 0.0 else delivered_at)
            except Exception as error:
                self._log_activity({
                    "event": "edge.activity_state.reconcile_failed",
                    "channel_id": mark.channel_id,
                    "reason": type(error).__name__})
                ok = False
                continue
            # guardの頻度写しへ投稿時刻を戻す（キーの二重はguard側で防ぐ）。
            self._guard.add_post_time(
                mark.channel_id, mark.posted_at, mark.idempotency_key)
            if mark.scope == "adapter" and result["outcome"] in (
                    "applied", "superseded"):
                if result["last_activity_at"] is not None:
                    self._last_activity_at[mark.channel_id] = max(
                        result["last_activity_at"],
                        self._last_activity_at.get(
                            mark.channel_id, 0.0))
                if result["consecutive_posts"] is not None:
                    self._consecutive[mark.channel_id] = \
                        result["consecutive_posts"]
                    self._guard.restore_consecutive(
                        {mark.channel_id:
                         result["consecutive_posts"]})
            self._log_activity({
                "event": "edge.activity_state.reconciled",
                "channel_id": mark.channel_id,
                "scope": mark.scope,
                "outcome": result["outcome"],
                "consecutive_posts": result["consecutive_posts"],
                "last_activity_at": result["last_activity_at"]})
        return ok

    def reconcile_delivered(self, now: float) -> bool:
        """egress再送後に未計上配送を照合する（worker用公開API）。"""
        return self._reconcile_pending_deliveries(now)

    def _persist_activity(self, channel_id: str, now: float,
                          kind: str = "activity") -> bool:
        """現在の写しを保存する。未接続なら常に成功扱い。"""
        if self._activity_store is None:
            return True
        try:
            self._activity_store.save(
                channel_id,
                self._last_activity_at[channel_id],
                self._consecutive.get(channel_id, 0),
                now if now > 0.0 else
                self._last_activity_at[channel_id],
                kind=kind)
        except Exception as error:
            self._log_activity({
                "event": "edge.activity_state.save_failed",
                "channel_id": channel_id,
                "reason": type(error).__name__})
            return False
        return True

    def activity_snapshot(self) -> dict[str, dict]:
        """観測用の活動状態（時刻と数値のみ、本文なし）。"""
        post_times = self._guard.post_times_snapshot()
        snapshot: dict[str, dict] = {}
        for channel_id in sorted(
                set(self._last_activity_at) | set(post_times)):
            snapshot[channel_id] = {
                "last_activity_at":
                    self._last_activity_at.get(channel_id),
                "consecutive_posts":
                    self._consecutive.get(channel_id, 0),
                "post_times": post_times.get(channel_id, [])}
        return snapshot

    # -- 観測用 ---------------------------------------------------------
    @property
    def pending_count(self) -> int:
        return len(self._pending)

    def pending_dead_letters(self) -> list[dict]:
        """試行上限を超えて放棄したpending。メタデータのみ。

        store注入時はDB直読のため、整理CLIで破棄された分は
        次回観測で滞留件数から消える（第274波）。
        """
        if self._dead_letter_store is not None:
            return self._dead_letter_store.pending_dead_letters()
        return list(self._pending_dead)

    @property
    def ack_log(self) -> list[dict]:
        return [
            {"request_id": r.request_id, "ok": r.ok, "status": r.status}
            for r in self._ack_log
        ]

    # -- 影武者判断報告 -------------------------------------------------
    def _report_decision(self, result: Result, *, kind: str,
                         detected_at: float, now: float) -> Result:
        """最終判断をack outboxへ預ける（sink注入時のみ）。

        core_unavailable（pending再試行で最終判断が後から確定する）
        と ignored（候補なし）は判断として数えないため報告しない。
        本文・宛先・回答者は渡さない。
        """
        result = replace(
            result,
            detected_at=float(detected_at if detected_at > 0 else now))
        self._record_quality(result, kind=kind, now=now)
        if self._decision_report_sink is None:
            return result
        if result.status in ("ignored", "core_unavailable"):
            return result
        if not result.event_id or not kind:
            return result
        event_at = result.event_at if result.event_at > 0 else now
        try:
            self._decision_report_sink(result.event_id, {
                "kind": kind,
                "status": result.status,
                "reason_code": normalize_reason(result.reason),
                "event_at": float(event_at),
                "detected_at": float(
                    detected_at if detected_at > 0 else now),
                "guard_passed": bool(result.guard_passed),
            }, float(now))
        except Exception:
            self.shadow_decision_report_failures += 1
        return result

    def _record_quality(self, result: Result, *, kind: str,
                        now: float) -> None:
        """最終判断の品質verdictを機械分類器入口へ渡す（注入時のみ）。

        母集団は判断報告と同じ最終判断全件。生成文は分類入力として
        一時的に渡すだけで、sinkへは保存されない。失敗で判断・
        配送は止めず、件数で可視化する。
        """
        if self._quality_sink is None:
            return
        if result.status in ("ignored", "core_unavailable"):
            return
        if not result.event_id:
            self.shadow_quality_failures += 1
            return
        immediate, today = self._quality_context_counts.pop(
            result.event_id, (0, 0))
        instruction = result.edge_instruction
        try:
            outcome = self._quality_sink.record(DecisionSignals(
                verdict_id=result.event_id,
                status=result.status,
                reason=normalize_reason(result.reason),
                candidate_kind=result.candidate_kind or kind,
                guard_passed=bool(result.guard_passed),
                text=instruction.text if instruction is not None else "",
                context_immediate_items=immediate,
                context_today_items=today,
                event_at=float(result.event_at
                               if result.event_at > 0 else now),
                decided_at=float(now)))
            if not outcome.get("ok"):
                self.shadow_quality_failures += 1
        except Exception:
            self.shadow_quality_failures += 1

    @staticmethod
    def _report_kind(candidate_kind: str,
                     generation_kind: GenerationKind | None) -> str:
        # 定期生成は生成kindを起動条件とし、候補判断はcandidate.kind。
        if generation_kind is not None and generation_kind.value in (
                "summary", "long_note", "persona_post"):
            return generation_kind.value
        return candidate_kind

    def report_queue_full(self, prepared: Prepared,
                          detected_at: float, now: float) -> Result:
        """生成キュー溢れのdefer判断を報告してResultを返す。"""
        candidate = prepared.candidate
        result = Result(
            "defer", "queue_full", candidate_kind=candidate.kind,
            event_id=candidate.event_id,
            event_at=prepared.activity_at or candidate.created_at,
            guard_passed=True)
        return self._report_decision(
            result, kind=candidate.kind,
            detected_at=detected_at, now=now)

    # -- 段階1: Edge候補抽出・事前判定・最小文脈 ----------------------
    def prepare(self, event: dict, now: float) -> Prepared | Result:
        candidates = self._extractor.extract(event)
        if not candidates:
            return Result("ignored", "no_candidate")
        candidate = candidates[0]

        # 配送済みなのに未計上の分があれば、活動遷移の前に補正する。
        # 補正できない間は新しい遷移を閉じる（候補は処理済みに
        # しないので再配送で再試行できる）。
        if not self._reconcile_pending_deliveries(now):
            return self._report_decision(Result(
                "rejected", "activity_state_save_failed",
                candidate_kind=candidate.kind,
                event_id=candidate.event_id,
                event_at=candidate.created_at),
                kind=candidate.kind, detected_at=now, now=now)

        # 活動間隔の実測: 前回活動からこの発言までの空白を時間で測る。
        # 発言時刻が使える範囲ならそれを、無ければ検知時刻を使う。
        # 初回（前回活動なし）は0とし、起動直後に回復・寂しさを
        # 捏造しない。時刻が巻き戻る入力でも負値にはしない。
        event_at = candidate.created_at
        if not (0.0 < event_at <= now + 300.0):
            event_at = now
        previous = self._last_activity_at.get(candidate.channel_id)
        if previous is not None and previous > \
                event_at + FUTURE_ACTIVITY_TOLERANCE_SECONDS:
            # 未来へ大きくずれた復元値は時計異常・破損として捨てる。
            # 空白を捏造せず初期値（間隔0）へ倒し、ログへ明示する。
            self._log_activity({
                "event": "edge.activity_state.corrupt",
                "channel_id": candidate.channel_id,
                "reason": "last_activity_at_in_future",
                "fallback": "initial_values"})
            previous = None
        hours_since_activity = (
            max(0.0, event_at - previous) / 3600.0
            if previous is not None else 0.0)
        previous_consecutive = self._consecutive.get(
            candidate.channel_id)
        self._last_activity_at[candidate.channel_id] = max(
            event_at, previous or event_at)

        # 人間の発言で連続投稿カウントを戻す（Edge guardと写しを同期）。
        self._guard.note_human_activity(candidate.channel_id)
        self._consecutive[candidate.channel_id] = 0

        # 新しい活動時刻をCoreへ渡す前に永続化する。Coreが空白を
        # 休息として消費した後に落ちても、再起動後に同じ空白を
        # 再供給しないためである。保存できなければCoreへ渡さず
        # 閉じ、写しも巻き戻す（候補は処理済みにしないので、
        # 再配送されれば同じ空白で再試行できる）。
        if not self._persist_activity(candidate.channel_id, now,
                                      kind="human"):
            if previous is None:
                self._last_activity_at.pop(candidate.channel_id, None)
            else:
                self._last_activity_at[candidate.channel_id] = previous
            if previous_consecutive is None:
                self._consecutive.pop(candidate.channel_id, None)
            else:
                self._consecutive[candidate.channel_id] = \
                    previous_consecutive
            self._guard.restore_consecutive(
                {candidate.channel_id: previous_consecutive or 0})
            return self._report_decision(Result(
                "rejected", "activity_state_save_failed",
                candidate_kind=candidate.kind,
                event_id=candidate.event_id, event_at=event_at),
                kind=candidate.kind, detected_at=now, now=now)

        consent_ok = self._consent_ok(candidate)
        if not consent_ok:
            self._extractor.mark_processed(candidate.event_id, at=now)
            return self._report_decision(Result(
                "rejected", "consent_missing",
                candidate_kind=candidate.kind,
                event_id=candidate.event_id, event_at=event_at),
                kind=candidate.kind, detected_at=now, now=now)

        verdict = self._guard.precheck(candidate, now)
        if not verdict.allowed:
            self._extractor.mark_processed(candidate.event_id, at=now)
            return self._report_decision(Result(
                "rejected", normalize_reason(
                    verdict.reason, fallback="gateway_rejected"),
                candidate_kind=candidate.kind,
                event_id=candidate.event_id, event_at=event_at),
                kind=candidate.kind, detected_at=now, now=now)

        # イベントをSQL記憶へ記録してから、鮮度階層予算内で文脈を引く。
        # 音声文字起こし候補はkindを明示し、音声同意撤回で音声分だけ
        # 消せるようにする（それ以外はtext）。
        self._memory.record(
            candidate.channel_id, candidate.author_id,
            candidate.text, candidate.created_at,
            kind=(MEMORY_KIND_VOICE_TRANSCRIPT
                  if candidate.kind == "voice_transcript"
                  else MEMORY_KIND_TEXT))
        context = self._memory.context_for(candidate, now)
        if self._quality_sink is not None:
            self._quality_context_counts[candidate.event_id] = (
                sum(1 for item in context.items
                    if item.tier == "immediate"),
                sum(1 for item in context.items
                    if item.tier == "today"))
        return Prepared(candidate=candidate, context=context,
                        consent_ok=consent_ok,
                        hours_since_activity=hours_since_activity,
                        activity_at=event_at, prepared_at=now)

    def _consent_ok(self, candidate: Candidate) -> bool:
        if candidate.kind == "voice_transcript":
            return self._consent.is_consented(candidate.author_id,
                                              VOICE_CONSENT_SCOPE)
        return True

    # -- 段階2: Core判断・生成 ------------------------------------------
    def request_core(self, prepared: Prepared, now: float,
                     kind: GenerationKind = GenerationKind.REPLY
                     ) -> CoreInstruction:
        if self._core is None:
            raise CoreUnavailable("core not configured")
        candidate = prepared.candidate
        context_text = self._context_text(prepared)
        signals = Signals(
            mentioned=candidate.kind == "mention",
            is_reply=candidate.kind == "reply",
            hours_since_activity=prepared.hours_since_activity,
            consecutive_posts=self._consecutive.get(candidate.channel_id, 0),
            importance=max(0.0, min(1.0, candidate.priority / 100.0)),
        )
        try:
            return self._core.handle_decide(
                tenant_id=self._tenant_id,
                token=self._token,
                request_id=candidate.event_id,
                kind=kind,
                context=context_text,
                signals=signals,
                destination=candidate.channel_id,
                now=now,
                reply_to=candidate.reply_to,
                delivery_action="reply" if candidate.reply_to else "post",
            )
        except GatewayError:
            raise
        except Exception as exc:  # 通信失敗相当はCore停止として扱う
            raise CoreUnavailable(type(exc).__name__) from exc

    @staticmethod
    def _context_text(prepared: Prepared) -> str:
        lines = [
            f"[{item.tier}] {item.author_id}: {item.text}"
            for item in prepared.context.items
        ]
        candidate = prepared.candidate
        lines.append(f"[candidate:{candidate.kind}] "
                     f"{candidate.author_id}: {candidate.text}")
        return "\n".join(lines)

    # -- 段階3: 署名検証・変換・guard再検証・egress・ack ---------------
    def _record_ack(self, request_id: str, ok: bool, status: str,
                    attempts: int, now: float) -> None:
        self._ack_log.append(_AckRecord(request_id, ok, status, attempts))
        if self._ack_sink is not None:
            # ack outboxへ預ける。Coreへの実返却はワーカーが行う。
            self._ack_sink(request_id, ok, status, attempts, now)

    def _reject_after_decide(self, prepared: Prepared,
                             core_instruction: CoreInstruction,
                             edge_instruction: EdgeInstruction,
                             reason: str, now: float,
                             generation_kind: GenerationKind | None = None
                             ) -> Result:
        """Core判断後に配送を止めた場合もnackをCoreへ返す。

        decideが成立した時点でCore側に冪等記録が残るため、ackを
        返さないとCore側では配送結果不明のまま滞留する。理由は
        機械判定用コードだけを status へ入れる（本文は含めない）。
        """
        candidate = prepared.candidate
        self._record_ack(candidate.event_id, False,
                         f"rejected:{reason}", 0, now)
        self._extractor.mark_processed(candidate.event_id, at=now)
        result = Result(
            "rejected",
            normalize_reason(reason, fallback="gateway_rejected"),
            edge_instruction=edge_instruction,
            core_action=core_instruction.action.value,
            candidate_kind=candidate.kind,
            event_id=candidate.event_id,
            event_at=prepared.activity_at or candidate.created_at,
            guard_passed=False)
        return self._report_decision(
            result,
            kind=self._report_kind(candidate.kind, generation_kind),
            detected_at=prepared.prepared_at or now, now=now)

    def deliver(self, prepared: Prepared, core_instruction: CoreInstruction,
                now: float,
                generation_kind: GenerationKind | None = None) -> Result:
        candidate = prepared.candidate
        edge_instruction = self._translate(prepared, core_instruction)
        # Core署名をEdge側で直接検証する。付け直しはしない。
        if not verify_signature(edge_instruction, self._verify_public_key):
            return self._reject_after_decide(
                prepared, core_instruction, edge_instruction,
                "core_bad_signature", now,
                generation_kind=generation_kind)

        # 同意は配送直前に再照会する（生成中の撤回を捕まえるため）。
        # 宛先あり（メンション／返信）は連続制限の対象外であり、
        # guard側の契約に合わせて候補種別を渡す。
        consent_ok = self._consent_ok(candidate)
        verdict = self._guard.verify(
            edge_instruction, now, consent_ok=consent_ok,
            addressed=candidate.kind in ("mention", "reply"))
        if not verdict.allowed:
            return self._reject_after_decide(
                prepared, core_instruction, edge_instruction,
                verdict.reason, now, generation_kind=generation_kind)

        # 未計上配送の補正が済むまで新しい配送を閉じる。
        if not self._reconcile_pending_deliveries(now):
            return self._reject_after_decide(
                prepared, core_instruction, edge_instruction,
                "activity_state_save_failed", now,
                generation_kind=generation_kind)

        # 自分の配送も活動として記録し、次の候補までの空白を測る。
        if prepared.activity_at > 0.0:
            activity_at = prepared.activity_at + max(
                0.0, now - prepared.prepared_at)
        else:
            activity_at = now

        # 配送前に計上マークを残す。配送直後・保存前に落ちても
        # outbox照合で1回だけ補正できる。マークを残せない配送は
        # 数え漏らすため、配送せず閉じる。
        mark_state = None
        if self._activity_store is not None \
                and edge_instruction.action != "silence":
            try:
                mark_state = \
                    self._activity_store.begin_delivery_count(
                        edge_instruction.idempotency_key,
                        candidate.channel_id, "adapter", now,
                        activity_at, now)
            except Exception as error:
                self._log_activity({
                    "event": "edge.activity_state.save_failed",
                    "channel_id": candidate.channel_id,
                    "reason": type(error).__name__})
                return self._reject_after_decide(
                    prepared, core_instruction, edge_instruction,
                    "activity_state_save_failed", now,
                    generation_kind=generation_kind)

        ack = self._egress.deliver(edge_instruction, now)
        self._record_ack(candidate.event_id, ack.ok, ack.status,
                         ack.attempts, now)
        self._extractor.mark_processed(candidate.event_id, at=now)

        if ack.ok and ack.status == "delivered" \
                and edge_instruction.action != "silence":
            self._guard.note_posted(
                candidate.channel_id, now,
                delivery_key=edge_instruction.idempotency_key)
            self._consecutive[candidate.channel_id] = \
                self._consecutive.get(candidate.channel_id, 0) + 1
            previous = self._last_activity_at.get(candidate.channel_id)
            self._last_activity_at[candidate.channel_id] = max(
                activity_at, previous or activity_at)
            # 活動保存・投稿時刻・計上完了を同一トランザクションで
            # 永続化する。失敗しても配送は取り消せないため、メモリの
            # 写しは進めたままログへ明示し、pendingマークとoutbox
            # 照合で次回prepare/deliver・再起動時に補正する。
            if self._activity_store is None:
                self._persist_activity(candidate.channel_id, now)
            else:
                try:
                    self._activity_store.complete_delivery_count(
                        edge_instruction.idempotency_key,
                        candidate.channel_id,
                        self._last_activity_at[candidate.channel_id],
                        self._consecutive[candidate.channel_id],
                        now, now)
                except Exception as error:
                    self._log_activity({
                        "event": "edge.activity_state.save_failed",
                        "channel_id": candidate.channel_id,
                        "reason": type(error).__name__})
            self._memory.record(candidate.channel_id, self._self_author_id,
                                edge_instruction.text, now)
        elif ack.status == "duplicate" and mark_state == "pending":
            # 既に配送済みだが未計上（落下窓の再試行）。照合で補正する。
            self._reconcile_pending_deliveries(now)
        elif self._activity_store is not None \
                and edge_instruction.action != "silence" \
                and ack.status in ("rejected", "dead_letter"):
            # 未配送が確定したマークは捨てる（失敗しても次回照合で
            # outbox状態から機械的に捨てられる）。
            try:
                self._activity_store.discard_delivery_count(
                    edge_instruction.idempotency_key)
            except Exception as error:
                self._log_activity({
                    "event": "edge.activity_state.save_failed",
                    "channel_id": candidate.channel_id,
                    "reason": type(error).__name__})

        if core_instruction.action is Action.SILENCE:
            status = "silence"
        elif core_instruction.action is Action.DEFER:
            status = "defer"
        elif ack.status == "duplicate":
            status = "duplicate"
        elif ack.ok:
            status = "delivered"
        else:
            status = "rejected"
        # 理由コード: Core判断理由（自由意志・一次判定・生成結果）を
        # 正とし、配送側で確定した理由（重複・配送失敗・旧Coreの
        # silence_no_post）だけをack detailから補う。例外型名等の
        # 自由文は語彙外として delivery_failed へ倒す。
        core_reason = normalize_reason(
            getattr(core_instruction, "decision_reason", ""))
        if status in ("silence", "defer"):
            reason = core_reason or normalize_reason(
                ack.detail, fallback="silence_no_post"
                if status == "silence" else "core_unavailable")
        elif status == "duplicate":
            reason = "already_delivered"
        elif status == "rejected":
            reason = normalize_reason(
                ack.detail, fallback="delivery_failed")
        else:
            reason = core_reason
        result = Result(
            status, reason, ack=ack,
            edge_instruction=edge_instruction,
            core_action=core_instruction.action.value,
            candidate_kind=candidate.kind,
            event_id=candidate.event_id,
            event_at=prepared.activity_at or candidate.created_at,
            guard_passed=True)
        return self._report_decision(
            result,
            kind=self._report_kind(candidate.kind, generation_kind),
            detected_at=prepared.prepared_at or now, now=now)

    def _translate(self, prepared: Prepared,
                   core_instruction: CoreInstruction) -> EdgeInstruction:
        """署名対象字段をすべてそのまま写し、署名も引き継ぐ。"""
        return EdgeInstruction(
            instruction_id=core_instruction.instruction_id,
            idempotency_key=core_instruction.idempotency_key,
            action=core_instruction.delivery_action,
            channel_id=core_instruction.destination,
            text=core_instruction.text,
            expires_at=core_instruction.expires_at,
            reply_to=core_instruction.reply_to,
            tenant_id=core_instruction.tenant_id,
            core_action=core_instruction.action.value,
            model=core_instruction.model,
            estimated_yen=core_instruction.estimated_yen,
            signature=core_instruction.signature,
        )

    # -- 全体: 1イベントを1周させる --------------------------------------
    def decide_and_deliver(self, prepared: Prepared, now: float,
                           kind: GenerationKind = GenerationKind.REPLY
                           ) -> Result:
        """検知済み候補の判断・配送（遅い段階）。

        event_pipeline が検知（prepare）と分離して呼ぶ公開API。
        Core停止はpending退避、上限・認証等はrejectedで閉じる。
        """
        try:
            core_instruction = self.request_core(prepared, now, kind=kind)
        except CoreUnavailable:
            self._stash_pending(prepared, now)
            self._observe_escalation(
                "core_unavailable", True, "core_unavailable", now)
            return Result(
                "core_unavailable", "pending",
                candidate_kind=prepared.candidate.kind,
                event_id=prepared.candidate.event_id,
                event_at=prepared.activity_at
                or prepared.candidate.created_at,
                guard_passed=True)
        except GatewayError as exc:
            # 上限到達・認証・緊急停止など。投稿せず沈黙として閉じる。
            # 固定事実の予算超過だけは運用通知へ配線する。
            self._alert_pinned_budget(exc, now)
            self._extractor.mark_processed(prepared.candidate.event_id, at=now)
            result = Result(
                "rejected", gateway_error_reason(exc),
                candidate_kind=prepared.candidate.kind,
                event_id=prepared.candidate.event_id,
                event_at=prepared.activity_at
                or prepared.candidate.created_at,
                guard_passed=True)
            return self._report_decision(
                result,
                kind=self._report_kind(prepared.candidate.kind, kind),
                detected_at=prepared.prepared_at or now, now=now)
        # 生成が成立したため固定事実予算超過は解消として報告する
        # （未発生なら遷移なしで何も送らない）。
        self._observe_escalation(
            "pinned_budget_exceeded", False, "recovered", now)
        return self.deliver(prepared, core_instruction, now,
                            generation_kind=kind)

    def _observe_escalation(self, kind: str, active: bool,
                            reason_code: str, now: float) -> None:
        reporter = self._escalation_reporter
        if reporter is None:
            return
        try:
            reporter.observe(kind, active, reason_code, now)
        except Exception:
            pass  # 報告失敗で判断・配送の閉じ方を変えない

    def _alert_pinned_budget(self, exc: Exception, now: float) -> None:
        if not isinstance(exc, PinnedFactsBudgetExceededError):
            return
        # 固定事実予算超過はEdge側事象としてescalation報告する
        # （第273波。従来 budget_alert_sink は本番未配線だった）。
        # 運ぶのはkind・理由コード・時刻だけで、件数・トークン数
        # は報告へ含めない。
        self._observe_escalation(
            "pinned_budget_exceeded", True,
            "pinned_facts_budget_exceeded", now)
        if self._budget_alert_sink is None:
            return
        try:
            self._budget_alert_sink({**exc.alert_metadata(), "at": now})
        except Exception:
            pass  # 通知失敗で生成拒否の閉じ方を変えない

    def process_event(self, event: dict, now: float,
                      kind: GenerationKind = GenerationKind.REPLY) -> Result:
        prepared = self.prepare(event, now)
        if isinstance(prepared, Result):
            return prepared
        return self.decide_and_deliver(prepared, now, kind=kind)

    def _stash_pending(self, prepared: Prepared, now: float,
                       attempts: int = 0) -> None:
        event_id = prepared.candidate.event_id
        if event_id in self._pending_ids:
            return
        if len(self._pending) >= self._max_pending:
            # 上限超過分は放棄する（無制限に溜めて暴走しない）。
            self._extractor.mark_processed(event_id, at=now)
            return
        next_at = now + self._pending_backoff_base * (2 ** attempts)
        self._pending.append(_PendingEntry(prepared, attempts, next_at))
        self._pending_ids.add(event_id)

    def retry_pending(self, now: float,
                      kind: GenerationKind = GenerationKind.REPLY
                      ) -> list[Result]:
        """期限が来たpendingだけを再試行する。外部ワーカーが回す。

        Coreへ到達できなければbackoffして次回へ回し、試行上限を
        超えたらdead letterへ移して放棄する。期限前のものには触らない。
        """
        due = [e for e in self._pending if e.next_attempt_at <= now]
        results: list[Result] = []
        for entry in due:
            self._pending.remove(entry)
            self._pending_ids.discard(entry.prepared.candidate.event_id)
            try:
                instruction = self.request_core(entry.prepared, now,
                                                kind=kind)
            except CoreUnavailable:
                attempts = entry.attempts + 1
                if attempts >= self._pending_max_attempts:
                    event_id = entry.prepared.candidate.event_id
                    self._extractor.mark_processed(event_id, at=now)
                    if self._dead_letter_store is not None:
                        self._dead_letter_store.add_pending_dead(
                            event_id, attempts, "core_unavailable", now)
                    else:
                        self._pending_dead.append({
                            "event_id": event_id, "attempts": attempts,
                            "reason": "core_unavailable", "at": now})
                    self._observe_escalation(
                        "core_unavailable", True,
                        "core_unavailable", now)
                    self._observe_escalation(
                        "dead_letter_backlog", True,
                        "dead_letter_backlog", now)
                    dead = Result(
                        "rejected", "pending_dead_letter",
                        candidate_kind=entry.prepared.candidate.kind,
                        event_id=event_id,
                        event_at=entry.prepared.activity_at
                        or entry.prepared.candidate.created_at,
                        guard_passed=True)
                    results.append(self._report_decision(
                        dead,
                        kind=self._report_kind(
                            entry.prepared.candidate.kind, kind),
                        detected_at=entry.prepared.prepared_at or now,
                        now=now))
                else:
                    self._stash_pending(entry.prepared, now, attempts)
                    self._observe_escalation(
                        "core_unavailable", True,
                        "core_unavailable", now)
                    results.append(Result(
                        "core_unavailable", "pending",
                        candidate_kind=entry.prepared.candidate.kind,
                        event_id=entry.prepared.candidate.event_id,
                        event_at=entry.prepared.activity_at
                        or entry.prepared.candidate.created_at,
                        guard_passed=True))
                continue
            except GatewayError as exc:
                self._alert_pinned_budget(exc, now)
                self._extractor.mark_processed(
                    entry.prepared.candidate.event_id, at=now)
                rejected = Result(
                    "rejected", gateway_error_reason(exc),
                    candidate_kind=entry.prepared.candidate.kind,
                    event_id=entry.prepared.candidate.event_id,
                    event_at=entry.prepared.activity_at
                    or entry.prepared.candidate.created_at,
                    guard_passed=True)
                results.append(self._report_decision(
                    rejected,
                    kind=self._report_kind(
                        entry.prepared.candidate.kind, kind),
                    detected_at=entry.prepared.prepared_at or now,
                    now=now))
                continue
            results.append(self.deliver(
                entry.prepared, instruction, now, generation_kind=kind))
        return results
