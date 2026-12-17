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

機械署名が成立した提示は、配送・拒否のどちらでも ack_sink 経由で
ack outbox へ結果を預け、Core側に配送結果不明の滞留を作らない
（通常経路 integration.adapter と同じ契約）。署名前に閉じた提示
（候補失効・Core未設定・署名要求自体の失敗）はCoreに冪等記録が
無いためackを返さない。

入口は handle_message: 通常発言を機械判定して提案し、確認質問への
定型回答（「登録してよい」／「解除してよい」）で確定する。機械経路に
LLMは置かない。

第三者申告の投入経路: 他人へのメンション（mention_ids または本文の
<@id>）がちょうど1人だけある発言は、その他人を主体とする第三者
申告として投入する。主体は自由文の名前から推測しない。メンションが
複数他人へ及ぶ発言、主体未特定の第三者表現（「彼は」等）は誤帰属を
避けて投入しない。第三者申告は自動登録されず、確認質問が本人DMへ
提示され、確定は本人の定型回答だけが行う。申告者本人・他人・自由文
（定型の完全一致でない文）では確定しない。

照合報告（影武者probe照合の本番配線）: 候補が確定した直後、
ack outboxへ照合報告ack（status=probe_matched、request_idは候補
単位のprobe_id）を預ける。運ぶのは候補番号と時刻だけであり、本文・
宛先・回答者は含めない。記録するか否かはCore側の設定
（core.shadow_probe.enabled、既定無効、対象tenantのみ）が決め、
無効時はCoreが受け付けて捨てる。Edge側に第二の切替は置かない
（投入側と食い違うと照合だけ欠落して気付けないため）。報告の
預け入れ失敗で確定は巻き戻さず、失敗件数を数えて可視化する
（budget_alert_sinkと同じ既存契約）。

複数確認待ちの回答照合: 定型回答に返信先（reply_to）がある場合は、
提示メッセージID台帳で対象候補を一意に照合し、その候補だけを確定
する。reply_to が台帳に無い／他人の候補／種別不一致（登録回答を
解除候補へ等）では何も確定しない（最古一致へのフォールバックは
しない）。reply_to が無い場合は、種別一致の確認待ちがちょうど1件の
時だけその1件を確定し、複数ある時は曖昧として確定しない
（最古一致フォールバックは廃止し安全側へ倒す）。
"""
from __future__ import annotations

import re
from typing import Callable, Iterable, Protocol

from edge.contracts import Instruction as EdgeInstruction
from edge.contracts import verify_signature
from edge.egress import Egress
from edge.guard import Guard
from edge.pinned_classifier import classify, has_third_party_marker
from edge.pinned_delivery import ConfirmationDeliveryLane
from edge.pinned_registration import PinnedFactRegistry
from shared.wire import (PROBE_MATCHED_ACK_STATUS,
                         PinnedRegistrationBudgetExceededError,
                         WireInstruction, probe_id_for_candidate)


class MechanicalGatewayClient(Protocol):
    """定型確認質問への機械署名面。HTTPクライアントが将来持つ顔。"""

    def handle_mechanical_confirmation(
            self, *, tenant_id: str, token: str, request_id: str,
            destination: str, text: str,
            now: float | None = None) -> WireInstruction: ...


BudgetAlertSink = Callable[[dict], None]

# ackをack outboxへ渡す受け口。(request_id, ok, status, attempts, now)
# integration.adapter.AckSink と同形であり、AckOutbox.enqueue を
# そのまま渡せる。
AckSink = Callable[[str, bool, str, int, float], None]

# 確認質問（shared.wire 定型文）が指示する回答文。完全一致だけを
# 確定として扱い、自由文から同意を推測しない。
CONFIRM_ANSWER = "登録してよい"
UNPIN_ANSWER = "解除してよい"

# Discordのユーザーメンション表記。ロールメンション <@&id> は含まない。
_MENTION_RE = re.compile(r"<@!?(\d+)>")


def _mention_ids_in_text(text: str) -> list[str]:
    return _MENTION_RE.findall(text or "")


class PinnedConfirmationLane:
    """確認質問の提示と確定/棄却を束ねる接続役。stateは持たない。"""

    def __init__(self, *, registry: PinnedFactRegistry,
                 delivery: ConfirmationDeliveryLane,
                 core: MechanicalGatewayClient | None,
                 egress: Egress, guard: Guard,
                 verify_public_key: bytes | str,
                 tenant_id: str, token: str,
                 budget_alert_sink: BudgetAlertSink | None = None,
                 ack_sink: AckSink | None = None,
                 self_author_id: str = "",
                 escalation_reporter=None) -> None:
        self._registry = registry
        self._delivery = delivery
        self._core = core
        self._egress = egress
        self._guard = guard
        self._verify_public_key = verify_public_key
        self._tenant_id = tenant_id
        self._token = token
        self._budget_alert_sink = budget_alert_sink
        self._ack_sink = ack_sink
        # Edge側事象escalation報告（第273波、任意）。登録予算
        # 超過を固定事実予算超過として報告し、確定成功で解消する。
        self._escalation_reporter = escalation_reporter
        # 照合報告ackの預け入れ失敗件数（確定は止めず件数で可視化）。
        self.probe_match_report_failures = 0
        # 自分（Bot）へのメンションは主体指定ではないため除外する。
        self._self_author_id = str(self_author_id or "")

    # -- 入口: 通常発言の提案と確認質問への回答 -------------------------
    def handle_message(self, channel_id: str, author_id: str,
                       text: str, now: float,
                       reply_to: str | None = None,
                       mention_ids: Iterable[str] = ()) -> dict:
        """入口配線用: 1発言を機械判定し、必要なら提案／確定する。

        - 定型回答（完全一致のみ）は本人の確認待ち候補を確定する。
          reply_to があれば提示メッセージIDで一意照合し、不一致・
          他人の候補・種別不一致では確定しない。reply_to が無ければ
          種別一致がちょうど1件の時だけ確定し、複数では確定しない。
        - 他人へのメンションがちょうど1人の発言は第三者申告として
          投入する（主体=メンション先、申告者=発言者）。確認質問は
          本人DMへ提示され、申告者だけでは確定しない。
        - それ以外は本人申告として機械判定し、reject（通常発言）は
          監査台帳へ残さず閉じる。auto/confirm だけ registry へ渡す。
        戻り値はメタデータのみで本文を含まない。
        """
        body = (text or "").strip()
        author_id = str(author_id)
        if body in (CONFIRM_ANSWER, UNPIN_ANSWER):
            return self._handle_answer(author_id, body, now, reply_to)
        others: list[str] = []
        mentioned = [str(m) for m in (mention_ids or ())]
        for mid in mentioned + _mention_ids_in_text(body):
            if mid and mid != author_id \
                    and mid != self._self_author_id \
                    and mid not in others:
                others.append(mid)
        if len(others) > 1:
            # 主体が一意に決まらない。誰の事実か推測して投入しない。
            return {"decision": "reject", "category": None,
                    "reason": "ambiguous_subject",
                    "candidate_id": None, "delivery": None}
        if len(others) == 1:
            subject_id = others[0]
            # メンション表記は候補本文へ残さず「対象者」へ置き換える
            # （本人DMの確認質問で読み取れる形にし、ID表記を晒さない）。
            cleaned = _MENTION_RE.sub("対象者", body).strip()
            verdict = classify(cleaned, actor_role="third_party")
            if verdict.decision == "reject":
                return {"decision": "reject",
                        "category": verdict.category,
                        "candidate_id": None, "delivery": None}
            result = self.propose(channel_id, author_id, subject_id,
                                  cleaned, now)
            return {**result, "subject_id": subject_id,
                    "proposer_id": author_id}
        if has_third_party_marker(body):
            # 「彼は…」等で主体が特定できない。発言者本人の事実へ
            # 誤帰属させず、メンション付きの申告だけを受け付ける。
            verdict = classify(body, actor_role="third_party")
            if verdict.decision != "reject":
                return {"decision": "reject",
                        "category": verdict.category,
                        "reason": "subject_unidentified",
                        "candidate_id": None, "delivery": None}
            return {"decision": "reject", "category": verdict.category,
                    "candidate_id": None, "delivery": None}
        verdict = classify(body, actor_role="self")
        if verdict.decision == "reject":
            return {"decision": "reject", "category": verdict.category,
                    "candidate_id": None, "delivery": None}
        return self.propose(channel_id, author_id, author_id, body, now)

    def _handle_answer(self, author_id: str, body: str, now: float,
                       reply_to: str | None) -> dict:
        """定型回答の照合。確定できるのは本人の候補だけ。

        reply_to あり: 提示ID台帳で一意照合。不一致は無確定。
        reply_to なし: 種別一致が1件だけなら確定、複数は無確定
        （最古一致フォールバックはしない）。
        """
        kind = "pin" if body == CONFIRM_ANSWER else "unpin"
        pending = [c for c in
                   self._registry.pending_candidates_for_subject(
                       author_id, now)
                   if c["kind"] == kind]
        reply_id = str(reply_to or "").strip()
        if reply_id:
            candidate_id = self._delivery.candidate_for_message(reply_id)
            matched = [c for c in pending
                       if int(c["id"]) == candidate_id]
            if candidate_id is None or not matched:
                return {"decision": "reply_to_unmatched",
                        "candidate_id": None, "delivery": None}
            result = self.confirm(int(matched[0]["id"]), author_id, now)
            return {**result, "delivery": None,
                    "matched_by": "reply_to"}
        if not pending:
            return {"decision": "no_pending_candidate",
                    "candidate_id": None, "delivery": None}
        if len(pending) > 1:
            return {"decision": "ambiguous_pending_reply_required",
                    "candidate_id": None, "delivery": None,
                    "pending_count": len(pending)}
        result = self.confirm(int(pending[0]["id"]), author_id, now)
        return {**result, "delivery": None, "matched_by": "single_pending"}

    def _record_ack(self, request_id: str, ok: bool, status: str,
                    attempts: int, now: float) -> None:
        if self._ack_sink is not None:
            # ack outboxへ預ける。Coreへの実返却はワーカーが行う。
            self._ack_sink(request_id, ok, status, attempts, now)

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
            # 同一提示の署名済み再要求（冪等で沈黙が返る）。提示済み
            # 扱いとし、ackも返してCore側の滞留を閉じる（再送ackは
            # Core側で duplicate として数えるだけ）。
            self._record_ack(request_id, True, "duplicate", 0, now)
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
            self._record_ack(request_id, False,
                             "rejected:core_bad_signature", 0, now)
            return "bad_signature"
        verdict = self._guard.verify_mechanical(edge_instruction, now)
        if not verdict.allowed:
            self._record_ack(request_id, False,
                             f"rejected:{verdict.reason}", 0, now)
            return f"guard:{verdict.reason}"
        ack = self._egress.deliver(edge_instruction, now)
        self._record_ack(request_id, ack.ok, ack.status,
                         ack.attempts, now)
        if ack.ok and ack.status in ("delivered", "duplicate"):
            # 提示メッセージIDを候補へ紐付け、本人の返信（reply_to）
            # で対象候補を一意に照合できるようにする。
            self._delivery.record_presentation(
                candidate_id, ack.message_id, now)
            return "delivered"
        return f"egress:{ack.status}"

    # -- 確定・棄却 ------------------------------------------------------
    def confirm(self, candidate_id: int, actor_id: str, now: float,
                expires_at: float | None = None) -> dict:
        """本人/運用者の確認で確定し、配送を止める。

        登録予算超過で閉じた場合は運用通知へメタデータを渡してから
        例外をそのまま返す。候補は確認待ちのまま残り、整理後に
        再確定できる（安全事実を空白にしない）。

        確定直後に照合報告ackをack outboxへ預ける（影武者probe
        照合の本番配線）。ack_sink未注入の組み立てでは報告しない。
        預け入れ失敗で確定は巻き戻さず、失敗件数で可視化する。
        """
        try:
            result = self._registry.confirm(
                candidate_id, actor_id, now, expires_at=expires_at)
        except PinnedRegistrationBudgetExceededError as exc:
            self._alert(exc, now)
            raise
        self._delivery.close(candidate_id, "confirmed")
        if self._escalation_reporter is not None:
            try:
                self._escalation_reporter.observe(
                    "pinned_budget_exceeded", False, "recovered", now)
            except Exception:
                pass  # 報告失敗で確定は巻き戻さない
        if self._ack_sink is not None:
            try:
                self._ack_sink(
                    probe_id_for_candidate(candidate_id), True,
                    PROBE_MATCHED_ACK_STATUS, 0, now)
            except Exception:
                self.probe_match_report_failures += 1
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
        reporter = self._escalation_reporter
        if reporter is not None:
            try:
                reporter.observe(
                    "pinned_budget_exceeded", True,
                    "pinned_facts_budget_exceeded", now)
            except Exception:
                pass  # 報告失敗で登録拒否の閉じ方を変えない
        if self._budget_alert_sink is None:
            return
        try:
            self._budget_alert_sink({**exc.alert_metadata(), "at": now})
        except Exception:
            pass  # 通知失敗で登録拒否の閉じ方を変えない
