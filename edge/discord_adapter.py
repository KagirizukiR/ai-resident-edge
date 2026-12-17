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
class MentionPolicy:
    """送信egressのメンション通知方針（Gateway・REST両経路共通の正本）。

    生成文に @everyone / @here / ロールメンション（<@&id>）/
    ユーザーメンション（<@id>）が混入しても通知が飛ばないよう、
    既定は全て抑制する（allowed_mentions.parse = []）。本文中の
    メンション文字列自体は書き換えず、通知だけを止める。
    replied_user は返信（message_reference）先本人への通知。
    従来は両経路とも allowed_mentions 未指定で、Discord API既定
    （replied_user=false）により返信先は通知されなかったため、
    既存挙動を変えないよう既定 False とする。許可へ倒すのは
    設定 edge.egress.mention_* の明示だけ（tools/run_service.py）。
    """

    everyone: bool = False
    roles: bool = False
    users: bool = False
    replied_user: bool = False

    def payload(self) -> dict:
        """Discord API allowed_mentions オブジェクトへ写す。"""
        parse = [name for name, allowed in (
            ("everyone", self.everyone), ("roles", self.roles),
            ("users", self.users)) if allowed]
        return {"parse": parse,
                "replied_user": bool(self.replied_user)}

    def status(self) -> dict:
        return {"everyone": bool(self.everyone),
                "roles": bool(self.roles),
                "users": bool(self.users),
                "replied_user": bool(self.replied_user),
                "parse": self.payload()["parse"]}


# 既定は全抑制。設定で明示許可しない限り通知は飛ばない。
DEFAULT_MENTION_POLICY = MentionPolicy()


@dataclass(frozen=True)
class DiscordSendRequest:
    channel_id: str
    content: str
    reply_to_message_id: str | None = None
    # Discord側の二重投稿防止に使う冪等キー（nonce相当）。
    nonce: str = ""
    timeout_seconds: float = 10.0
    # メンション通知方針。両transportが必ずpayloadへ写すため、
    # 送信要求を作る全経路で抑制が構造的に効く。
    mention_policy: MentionPolicy = DEFAULT_MENTION_POLICY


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


def instruction_to_request(
        instruction: Instruction, timeout_seconds: float = 10.0,
        mention_policy: MentionPolicy = DEFAULT_MENTION_POLICY
        ) -> DiscordSendRequest:
    return DiscordSendRequest(
        channel_id=instruction.channel_id,
        content=instruction.text,
        reply_to_message_id=instruction.reply_to
        if instruction.action == "reply" else None,
        nonce=instruction.idempotency_key,
        timeout_seconds=timeout_seconds,
        mention_policy=mention_policy)


def make_sender(transport: DiscordTransport,
                timeout_seconds: float = 10.0,
                mention_policy: MentionPolicy = DEFAULT_MENTION_POLICY
                ) -> Callable[[Instruction], str]:
    """egressへ注入するsenderを作る。送信経路はegressだけに保つ。

    戻り値は配送先で採番されたメッセージID。egressがAckへ載せ、
    確認質問への返信照合（reply_to）に使う。
    """
    def sender(instruction: Instruction) -> str:
        result = transport.send_message(instruction_to_request(
            instruction, timeout_seconds, mention_policy))
        return str(getattr(result, "message_id", "") or "")
    return sender
