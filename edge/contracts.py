"""Edge共通契約。モジュール間の受け渡し型と署名だけを持つ。

ここには業務ロジックもstateも置かない。各モジュールはこの契約だけに
依存し、他モジュールの内部へ直接アクセスしない。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from shared.signing import (
    canonical_bytes,
    signing_payload,
    verify_payload,
)


@dataclass(frozen=True)
class Candidate:
    """edge.candidate が抽出した候補。"""

    event_id: str
    channel_id: str
    author_id: str
    kind: str  # "mention" | "reply" | "message" | "voice_transcript"
    text: str
    created_at: float  # epoch秒
    priority: int = 0
    reply_to: str | None = None


@dataclass(frozen=True)
class ContextItem:
    # "immediate" | "today" | "recent_7d" | "archive" | "pinned:<分類>"
    tier: str
    author_id: str
    text: str
    created_at: float


@dataclass(frozen=True)
class ContextPacket:
    """edge.memory が返す最小文脈。

    鮮度階層の項目は階層予算の内側に収まる。固定事実（pinned）は
    階層予算の外で常時全件入り、pinned_chars に別計上する。
    """

    items: tuple[ContextItem, ...] = ()
    total_chars: int = 0
    pinned_chars: int = 0


@dataclass(frozen=True)
class Instruction:
    """Coreから届く署名付き指示。

    署名は shared.signing の共通正規化表現に対するEd25519署名であり、
    Coreが秘密鍵で付けた署名をEdgeが公開鍵でそのまま直接検証する。
    Edge側に秘密鍵は無く、この型から署名を作る手段も持たない。
    """

    instruction_id: str
    idempotency_key: str
    action: str  # "post" | "reply" | "note" | "silence"
    channel_id: str
    text: str
    expires_at: float  # epoch秒
    reply_to: str | None = None
    tenant_id: str = ""
    core_action: str = ""
    model: str = ""
    estimated_yen: float = 0.0
    signature: str = ""

    def payload(self) -> dict:
        """署名対象の共通正規化表現。"""
        return signing_payload(
            tenant_id=self.tenant_id,
            instruction_id=self.instruction_id,
            idempotency_key=self.idempotency_key,
            core_action=self.core_action,
            delivery_action=self.action,
            destination=self.channel_id,
            reply_to=self.reply_to,
            text=self.text,
            expires_at=self.expires_at,
            model=self.model,
            estimated_yen=self.estimated_yen,
        )


@dataclass(frozen=True)
class Ack:
    """配送結果。ackは完了確認、nackは拒否・失敗の返却。"""

    ok: bool
    idempotency_key: str
    status: str  # "delivered" | "duplicate" | "rejected" | "dead_letter" | "retry"
    detail: str = ""
    attempts: int = 0
    # 配送先で採番されたメッセージID（Discord等）。確認質問への
    # 返信（reply_to）を候補へ一意に照合するために使う。送信先が
    # IDを返さない場合は空文字であり、その提示への返信照合は
    # できない（誤確定させず安全側へ倒す）。
    message_id: str = ""
    # 配送成立時刻（outboxのupdated_at）。配送直後落下の照合で、
    # 人間のリセット保存と配送の前後を機械判定するために使う。
    # 未配送は0。
    delivered_at: float = 0.0


@dataclass(frozen=True)
class GuardVerdict:
    allowed: bool
    reason: str = ""


def verify_signature(
        instruction: Instruction,
        public_keys: bytes | str | Iterable[bytes | str]) -> bool:
    """Core署名をEdge側で公開鍵だけを使って直接検証する。

    ローテーション重複期間は新旧の公開鍵を複数渡せる。
    """
    return verify_payload(
        instruction.payload(), instruction.signature, public_keys)


__all__ = [
    "Ack",
    "Candidate",
    "ContextItem",
    "ContextPacket",
    "GuardVerdict",
    "Instruction",
    "canonical_bytes",
    "verify_signature",
]
