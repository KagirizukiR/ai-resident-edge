"""client.ack: ack返却transportのクライアント側契約。

Edge配送ackをゲートウェイへ返す実通信面の形だけを定義する。
サーバ側へ直接渡す直結transportは配布対象外のサーバ側に置き、
ここへは持ち込まない。ackはメタデータのみで本文を持たない。
"""
from __future__ import annotations

from typing import Protocol


class AckTransport(Protocol):
    """ack返却の実通信面。失敗時は例外を投げる。"""

    def send_ack(self, payload: dict) -> dict: ...


class MockAckTransport:
    """決定的モック。失敗回数を指定して再送経路を検証できる。"""

    def __init__(self, fail_times: int = 0) -> None:
        self.sent: list[dict] = []
        self._fail_times = fail_times

    def send_ack(self, payload: dict) -> dict:
        if self._fail_times > 0:
            self._fail_times -= 1
            raise ConnectionError("mock ack transport failure")
        self.sent.append(dict(payload))
        return {"accepted": True, "duplicate": False, "reason": ""}


__all__ = ["AckTransport", "MockAckTransport"]
