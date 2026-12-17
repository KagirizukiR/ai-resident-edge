"""edge.discord_adapter: Discordとの境界。実接続はしない。

責務: Gatewayイベントの正規化と、送信要求の形の定義だけ。
実Gateway接続・実送信は、注入されたtransportの向こう側にある。
送信はegressの単一経路からだけ行い、ここはそのsenderを作る。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Protocol

from .contracts import Instruction


class DiscordTransportError(Exception):
    """transport側の失敗。再試行可否と待機秒・理由コードを持つ。

    retryable は単一egressの即時再試行ループで再試行してよいか。
    Retry-After待ちが要る429や401/403等は False とし、egressは
    その場でdead letterへ確定させる（再送はdead letter整理経路）。
    reason_code は列挙的な理由コードだけを持ち、自由文・本文は
    含めない。egressがdead letterの理由として台帳へ残す。
    """

    def __init__(self, message: str, *, retryable: bool = True,
                 retry_after_seconds: float = 0.0,
                 reason_code: str = "") -> None:
        super().__init__(message)
        self.retryable = retryable
        self.retry_after_seconds = retry_after_seconds
        self.reason_code = str(reason_code or "")


@dataclass(frozen=True)
class DiscordSendRequest:
    channel_id: str
    content: str
    reply_to_message_id: str | None = None
    # Discord側の二重投稿防止に使う冪等キー（nonce相当）。
    nonce: str = ""
    timeout_seconds: float = 10.0


@dataclass(frozen=True)
class DiscordSendResult:
    message_id: str
    channel_id: str


class DiscordTransport(Protocol):
    """実接続が実装すべき最小面。雛形ではモックだけが存在する。"""

    def send_message(self, request: DiscordSendRequest) -> DiscordSendResult:
        ...


class MockDiscordTransport:
    """決定的モック。失敗回数を指定して再試行経路を検証できる。"""

    def __init__(self, fail_times: int = 0) -> None:
        self.requests: list[DiscordSendRequest] = []
        self._fail_times = fail_times

    def send_message(self, request: DiscordSendRequest) -> DiscordSendResult:
        self.requests.append(request)
        if self._fail_times > 0:
            self._fail_times -= 1
            raise DiscordTransportError("mock transport failure",
                                        retryable=True,
                                        retry_after_seconds=1.0)
        return DiscordSendResult(
            message_id=f"mock-{len(self.requests)}",
            channel_id=request.channel_id)


def normalize_gateway_event(raw: dict, *, self_author_id: str = "") -> dict:
    """Discord GatewayのMESSAGE_CREATE相当を候補抽出の入力形へ写す。

    受け付ける形は、id/channel_id/author/content/timestamp/mentions/
    referenced_message を持つ辞書。欠けた字段は空として扱い、
    候補抽出側の規則で落とす。
    """
    author = raw.get("author") or {}
    mentions = raw.get("mentions") or []
    referenced = raw.get("referenced_message") or {}
    referenced_author = referenced.get("author") or {}
    timestamp = raw.get("timestamp_epoch", raw.get("created_at", 0.0))
    return {
        "event_id": str(raw.get("id", raw.get("event_id", ""))),
        "channel_id": str(raw.get("channel_id", "")),
        "author_id": str(author.get("id", raw.get("author_id", ""))),
        "text": str(raw.get("content", raw.get("text", ""))),
        "created_at": float(timestamp or 0.0),
        "is_bot": bool(author.get("bot", raw.get("is_bot", False))),
        "mentions_self": any(
            str(m.get("id", "")) == self_author_id for m in mentions
            if isinstance(m, dict)) or bool(raw.get("mentions_self")),
        "reply_to_self": bool(self_author_id) and
        str(referenced_author.get("id", "")) == self_author_id,
        "reply_to": (str(referenced["id"]) if referenced.get("id")
                     else raw.get("reply_to")),
        # メンション先の主体ID一覧。第三者申告の主体は自由文の
        # 名前推測ではなく、この機械的なメンションでだけ決める。
        "mention_ids": [str(m.get("id")) for m in mentions
                        if isinstance(m, dict) and m.get("id")]
                       or [str(m) for m in
                           (raw.get("mention_ids") or []) if m],
        "is_dm": bool(raw.get("is_dm"))
                 or str(raw.get("channel_id", "")).startswith("dm:"),
    }


def instruction_to_request(instruction: Instruction,
                           timeout_seconds: float = 10.0
                           ) -> DiscordSendRequest:
    return DiscordSendRequest(
        channel_id=instruction.channel_id,
        content=instruction.text,
        reply_to_message_id=instruction.reply_to
        if instruction.action == "reply" else None,
        nonce=instruction.idempotency_key,
        timeout_seconds=timeout_seconds)


def make_sender(transport: DiscordTransport,
                timeout_seconds: float = 10.0
                ) -> Callable[[Instruction], str]:
    """egressへ注入するsenderを作る。送信経路はegressだけに保つ。

    戻り値は配送先で採番されたメッセージID。egressがAckへ載せ、
    確認質問への返信照合（reply_to）に使う。
    """
    def sender(instruction: Instruction) -> str:
        result = transport.send_message(
            instruction_to_request(instruction, timeout_seconds))
        return str(getattr(result, "message_id", "") or "")
    return sender
