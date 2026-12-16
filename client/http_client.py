"""client.http_client: ゲートウェイへのHTTPクライアント（配布対象）。

TLS境界・必読:
この雛形は平文HTTPであり、localhost（loopback）限定である。
loopback以外の宛先はコードで拒否する。本番でEdge（相手方VM）と
ゲートウェイ（こちら側）を別ホスト間で接続する場合は、TLS終端
（証明書検証付きHTTPS、またはmTLS）をこのtransportの外側／
差し替え先で必ず用意すること。平文のまま外部ネットワークへ
出すことは、顧客トークンと最小文脈が盗聴・改竄されるため禁止である。

責務: HTTPの送り口だけを持つ。判断・生成・上限はゲートウェイ側、
候補抽出・guard・egressはEdgeの責務のままで、ここでは触らない。
依存は shared.wire の配線契約だけであり、サーバ側実装はimportしない。

- 認証: X-Tenant-Id ヘッダと顧客トークンのヘッダを形だけ整える。
  検証はゲートウェイ側が行う。
- リプレイ防止: 全POSTに nonce と timestamp を付ける。
  時刻窓と使用済みnonceの拒否はサーバ側が行う。
- 冪等: decide/ackの冪等キーはrequest_idである。
- ack返却: send_ack は ack outbox のtransport面としてそのまま使える。
- heartbeat: send_heartbeat は集計メトリクスだけを送る。本文は送らない。
"""
from __future__ import annotations

import http.client
import json
import secrets
import time
from typing import Callable

from shared.wire import (
    Action,
    AuthenticationError,
    ContextBudgetExceededError,
    ContractInactiveError,
    EmergencyStopError,
    GatewayError,
    GenerationKind,
    QuotaExceededError,
    Signals,
    WireInstruction,
)

LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost"}
MAX_BODY_BYTES = 256 * 1024
DEFAULT_TIMESTAMP_WINDOW_SECONDS = 300.0

_ERROR_TYPES = {
    cls.__name__: cls
    for cls in (AuthenticationError, ContractInactiveError,
                EmergencyStopError, QuotaExceededError,
                ContextBudgetExceededError, GatewayError)
}


class TransportError(Exception):
    """HTTP transport層の失敗。CoreErrorとは分ける。

    status: HTTPステータス（接続失敗時は0）。
    error: サーバーが返したエラー種別名（あれば）。
    """

    def __init__(self, message: str, *, status: int = 0,
                 error: str = "") -> None:
        super().__init__(message)
        self.status = status
        self.error = error


def _require_loopback(host: str) -> None:
    if host not in LOOPBACK_HOSTS:
        raise ValueError(
            "平文HTTP雛形はlocalhost限定である。"
            f"loopback以外の宛先は拒否する: {host!r}。"
            "本番はTLS終端を用意してtransportを差し替えること。")


def instruction_from_dict(data: dict) -> WireInstruction:
    return WireInstruction(
        tenant_id=str(data["tenant_id"]),
        request_id=str(data["request_id"]),
        action=Action(str(data["action"])),
        destination=str(data["destination"]),
        text=str(data["text"]),
        expires_at=float(data["expires_at"]),
        signature=str(data["signature"]),
        model=str(data.get("model", "")),
        estimated_yen=float(data.get("estimated_yen", 0.0)),
        instruction_id=str(data.get("instruction_id", "")),
        idempotency_key=str(data.get("idempotency_key", "")),
        delivery_action=str(data.get("delivery_action", "silence")),
        reply_to=data.get("reply_to"),
    )


class HttpCoreClient:
    """ゲートウェイと同じ顔（handle_decide / handle_ack）を持つHTTPクライアント。

    統合アダプタへそのまま注入できる。接続失敗・タイムアウト・
    5xxはConnectionErrorとして投げ、アダプタがゲートウェイ停止
    （pending退避）として扱う。認証・上限などの4xxは配線契約の
    エラー型へ戻し、アダプタがrejectedとして閉じる。
    """

    def __init__(self, *, tenant_id: str, token: str,
                 host: str = "127.0.0.1", port: int,
                 timeout_seconds: float = 10.0,
                 now_fn: Callable[[], float] = time.time,
                 nonce_fn: Callable[[], str] | None = None) -> None:
        _require_loopback(host)
        self._tenant_id = tenant_id
        self._token = token
        self._host = host
        self._port = int(port)
        self._timeout = float(timeout_seconds)
        self._now_fn = now_fn
        self._nonce_fn = nonce_fn or (lambda: secrets.token_hex(16))

    def handle_decide(self, *, tenant_id: str, token: str,
                      request_id: str, kind: GenerationKind, context: str,
                      signals: Signals, destination: str,
                      now: float | None = None,
                      reply_to: str | None = None,
                      delivery_action: str = "post") -> WireInstruction:
        payload = {
            "request_id": request_id,
            "kind": kind.value,
            "context": context,
            "signals": {
                "mentioned": signals.mentioned,
                "is_reply": signals.is_reply,
                "hours_since_activity": signals.hours_since_activity,
                "consecutive_posts": signals.consecutive_posts,
                "importance": signals.importance,
                "escalate_reply": signals.escalate_reply,
            },
            "destination": destination,
            "now": float(self._now_fn() if now is None else now),
            "reply_to": reply_to,
            "delivery_action": delivery_action,
        }
        result = self._post("/v1/decide", tenant_id, token, payload)
        return instruction_from_dict(result["instruction"])

    def handle_ack(self, *, tenant_id: str, token: str, request_id: str,
                   ok: bool, status: str, attempts: int = 0,
                   now: float | None = None) -> dict:
        return self._post("/v1/ack", tenant_id, token, {
            "request_id": request_id, "ok": bool(ok), "status": status,
            "attempts": int(attempts),
            "now": float(self._now_fn() if now is None else now),
        })

    def send_ack(self, payload: dict) -> dict:
        """ack outboxのtransport面（client.ack.AckTransport）。"""
        return self.handle_ack(
            tenant_id=self._tenant_id, token=self._token,
            request_id=str(payload["request_id"]), ok=bool(payload["ok"]),
            status=str(payload["status"]),
            attempts=int(payload.get("attempts", 0)),
            now=payload.get("now"))

    def send_heartbeat(self, payload: dict) -> dict:
        """edge.observe.HeartbeatSenderのsenderとして渡せる形。"""
        return self._post("/v1/heartbeat", self._tenant_id, self._token, {
            "at": float(payload.get("at", self._now_fn())),
            "version": str(payload.get("version", "")),
            "metrics": dict(payload.get("metrics") or {}),
        })

    def health(self) -> bool:
        try:
            status, _ = self._request("GET", "/v1/health", None, {})
        except ConnectionError:
            return False
        return status == 200

    def _post(self, path: str, tenant_id: str, token: str,
              payload: dict) -> dict:
        body = dict(payload)
        body["nonce"] = self._nonce_fn()
        body["timestamp"] = float(self._now_fn())
        status, result = self._request("POST", path, body, {
            "X-Tenant-Id": tenant_id,
            "Authorization": f"Bearer {token}",
        })
        if status == 200:
            return result
        error = str(result.get("error", ""))
        if status >= 500:
            raise ConnectionError(f"gateway http {status}: {error}")
        exc_type = _ERROR_TYPES.get(error)
        if exc_type is not None:
            raise exc_type(error)
        raise TransportError(f"gateway http {status}: {error}",
                             status=status, error=error)

    def _request(self, method: str, path: str, payload: dict | None,
                 headers: dict) -> tuple[int, dict]:
        body = None
        all_headers = dict(headers)
        if payload is not None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            all_headers["Content-Type"] = "application/json"
            all_headers["Content-Length"] = str(len(body))
        conn = http.client.HTTPConnection(
            self._host, self._port, timeout=self._timeout)
        try:
            conn.request(method, path, body=body, headers=all_headers)
            response = conn.getresponse()
            raw = response.read()
        except OSError as exc:
            raise ConnectionError(
                f"gateway unreachable: {type(exc).__name__}") from exc
        finally:
            conn.close()
        try:
            result = json.loads(raw.decode("utf-8")) if raw else {}
        except (ValueError, UnicodeDecodeError):
            result = {}
        return response.status, result if isinstance(result, dict) else {}


__all__ = ["HttpCoreClient", "LOOPBACK_HOSTS", "TransportError",
           "instruction_from_dict"]
