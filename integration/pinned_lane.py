"""integration.pinned_lane: 固定事実の確認質問配送レーン（配布対象）。

確認待ち候補の発生から提示・再提示・確定/棄却までを1手順に束ねる。
依存は edge/ と shared.wire の配線契約だけであり、サーバ側実装は
import しない。ゲートウェイ到達は注入されたクライアントの向こう側。

配送経路（単一egressを迂回しない）:
  registry.propose（機械判定）
    → 確認待ちなら delivery.enqueue（宛先決定・再提示間隔の台帳）
    → tick: registry が定型質問文を機械生成
    → core.handle_mechanical_confirmation（定型文だけへ機械署名。
      LLM・自由意志・上限予約を通らない）
    → 署名検証 → guard.verify_mechanical（kill switch・宛先契約）
    → egress.deliver（唯一の送信経路、冪等キー付き）

宛先は edge.pinned_delivery の契約どおり、本人申告は申告チャンネル、
第三者申告は本人DM（dm:<subject_id>）だけ。再提示は発生直後・1日後・
3日後の最大3回で、候補失効（7日）後は提示しない。

登録予算超過（件数・文字数）で確定が閉じた場合は、メタデータだけを
budget_alert_sink へ渡す。実配送（運用通知）は注入先（ops側）が担い、
本モジュールは外部送信しない。
"""
from __future__ import annotations

from typing import Callable, Protocol

from edge.contracts import Instruction as EdgeInstruction
from edge.contracts import verify_signature
from edge.egress import Egress
from edge.guard import Guard
from edge.pinned_delivery import ConfirmationDeliveryLane
from edge.pinned_registration import PinnedFactRegistry
from shared.wire import (PinnedRegistrationBudgetExceededError,
                         WireInstruction)


class MechanicalGatewayClient(Protocol):
    """定型確認質問への機械署名面。HTTPクライアントが将来持つ顔。"""

    def handle_mechanical_confirmation(
            self, *, tenant_id: str, token: str, request_id: str,
            destination: str, text: str,
            now: float | None = None) -> WireInstruction: ...


BudgetAlertSink = Callable[[dict], None]


class PinnedConfirmationLane:
    """確認質問の提示と確定/棄却を束ねる接続役。stateは持たない。"""

    def __init__(self, *, registry: PinnedFactRegistry,
                 delivery: ConfirmationDeliveryLane,
                 core: MechanicalGatewayClient | None,
                 egress: Egress, guard: Guard,
                 verify_public_key: bytes | str,
                 tenant_id: str, token: str,
                 budget_alert_sink: BudgetAlertSink | None = None) -> None:
        self._registry = registry
        self._delivery = delivery
        self._core = core
        self._egress = egress
        self._guard = guard
        self._verify_public_key = verify_public_key
        self._tenant_id = tenant_id
        self._token = token
        self._budget_alert_sink = budget_alert_sink

    # -- 提案から即時提示まで ------------------------------------------
    def propose(self, channel_id: str, proposer_id: str,
                subject_id: str, text: str, now: float,
                expires_at: float | None = None) -> dict:
        """発言を機械判定し、確認待ちなら台帳へ積んで即時提示する。"""
        result = self._registry.propose(
            channel_id, proposer_id, subject_id, text, now,
            expires_at=expires_at)
        if result["decision"] != "confirm":
            return {**result, "delivery": None}
        row = self._delivery.enqueue(
            self._registry.candidate(result["candidate_id"]), now)
        presented = self.tick(now)
        mine = [r for r in presented
                if r["candidate_id"] == result["candidate_id"]]
        return {**result, "delivery": mine[0] if mine else row}

    # -- 再提示 ----------------------------------------------------------
    def tick(self, now: float) -> list[dict]:
        """期限の来た確認質問を提示する。常駐ワーカーが時刻駆動で回す。"""
        return self._delivery.tick(
            now, lambda row: self._present(row, now))

    def _present(self, row: dict, now: float) -> str:
        candidate_id = int(row["candidate_id"])
        try:
            cand = self._registry.candidate(candidate_id)
        except ValueError:
            return "closed"  # 削除請求等で候補自体が消えた
        if cand["status"] != "pending" or cand["expires_at"] <= now:
            return "closed"
        if self._core is None:
            return "core_unavailable"
        prompt = self._registry.confirmation_prompt_for(candidate_id)
        # request_idは提示回数と失敗回数で決定的に作る。Core冪等は
        # 署名時点で記録されるため、guard拒否等で未配送のまま同じ
        # request_idを再提示すると沈黙が返り二度と届かない。失敗を
        # 挟んだ再試行だけ新しいrequest_idにし、egress冪等キーも
        # 連動させる（未配送が確定した失敗の再試行であり二重提示に
        # ならない）。
        request_id = (f"pinned-confirm-{candidate_id}-"
                      f"{int(row['presentations']) + 1}-"
                      f"{int(row['failures'])}")
        instruction = self._core.handle_mechanical_confirmation(
            tenant_id=self._tenant_id, token=self._token,
            request_id=request_id, destination=row["destination"],
            text=prompt, now=now)
        if instruction.action.value != "speak":
            # 同一提示の署名済み再要求（冪等で沈黙が返る）。提示済み扱い。
            return "delivered"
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
        if not verify_signature(edge_instruction, self._verify_public_key):
            return "bad_signature"
        verdict = self._guard.verify_mechanical(edge_instruction, now)
        if not verdict.allowed:
            return f"guard:{verdict.reason}"
        ack = self._egress.deliver(edge_instruction, now)
        if ack.ok and ack.status in ("delivered", "duplicate"):
            return "delivered"
        return f"egress:{ack.status}"

    # -- 確定・棄却 ------------------------------------------------------
    def confirm(self, candidate_id: int, actor_id: str, now: float,
                expires_at: float | None = None) -> dict:
        """本人/運用者の確認で確定し、配送を止める。

        登録予算超過で閉じた場合は運用通知へメタデータを渡してから
        例外をそのまま返す。候補は確認待ちのまま残り、整理後に
        再確定できる（安全事実を空白にしない）。
        """
        try:
            result = self._registry.confirm(
                candidate_id, actor_id, now, expires_at=expires_at)
        except PinnedRegistrationBudgetExceededError as exc:
            self._alert(exc, now)
            raise
        self._delivery.close(candidate_id, "confirmed")
        return result

    def reject(self, candidate_id: int, actor_id: str,
               now: float) -> None:
        self._registry.reject_candidate(candidate_id, actor_id, now)
        self._delivery.close(candidate_id, "rejected")

    def delete_subject(self, subject_id: str, now: float) -> dict:
        """削除請求: 候補・監査（registry）と配送台帳の両方を消す。"""
        candidates = self._registry.delete_subject(subject_id, now)
        deliveries = self._delivery.delete_subject(subject_id)
        return {"candidates_deleted": candidates,
                "deliveries_deleted": deliveries}

    def _alert(self, exc: PinnedRegistrationBudgetExceededError,
               now: float) -> None:
        if self._budget_alert_sink is None:
            return
        try:
            self._budget_alert_sink({**exc.alert_metadata(), "at": now})
        except Exception:
            pass  # 通知失敗で登録拒否の閉じ方を変えない
