"""client.http_client: ゲートウェイへのHTTP(S)クライアント（配布対象）。

TLS境界・必読（顧客VM前提で確定した方式）:
Edgeは顧客VM上で常駐し、接続は常にEdge→Coreの外向きだけである。
顧客VM側に待ち受けポートもサーバー証明書も置かない。TLS終端は
Core側（core.http_server）が行い、Edgeは証明書検証付きHTTPSで
接続する（use_tls=True）。証明書は公開CA（ドメイン確定時、OS標準の信頼ストアで検証）か、
ドメイン未確定時の自己署名＋指紋ピン留め（ca_file に自己署名
証明書そのものを置き、pinned_cert_sha256 で帯域外照合した
指紋と一致する証明書だけを受ける）のどちらかである。
mTLSは任意の追加層で、client_cert_file/client_key_file を
渡した場合だけ有効になる。ピン留めは検証の置換ではなく追加層
であり、証明書検証・ホスト名検証は常時有効のままである。

fail-closed: loopback以外への平文接続はコードで拒否する。
TLS接続が失敗しても平文へフォールバックしない。証明書検証失敗は
TransportError(code="tls_certificate_invalid", retryable=False) と
して区別し、接続失敗・timeout（retryable=True）と分ける。
再試行の所有者はここではなくpendingワーカーであり、本クライアント
は1回だけ試す。失敗は on_transport_failure コールバックへ
メタデータだけ（コード・再試行可否・時刻。トークン・本文なし）を
渡して機械記録できるようにする。

責務: HTTPの送り口だけを持つ。判断・生成・上限はゲートウェイ側、
候補抽出・guard・egressはEdgeの責務のままで、ここでは触らない。
依存は shared.wire の配線契約だけであり、サーバ側実装はimportしない。

- 認証: X-Tenant-Id ヘッダと顧客トークンのヘッダを形だけ整える。
  検証はゲートウェイ側が行う。
- リプレイ防止: 全POSTに nonce と timestamp を付ける。
  時刻窓と使用済みnonceの拒否はサーバ側が行う。
- 冪等: decide/ackの冪等キーはrequest_idである。
- ack返却: send_ack は ack outbox のtransport面としてそのまま使える。
- 機械署名: handle_mechanical_confirmation は固定事実の確認質問
  （定型文だけ）の署名面であり、確認質問レーンへそのまま注入できる。
- heartbeat: send_heartbeat は集計メトリクスだけを送る。本文は送らない。
"""
from __future__ import annotations

import hashlib
import http.client
import json
import secrets
import ssl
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
    code: 機械判定用コード（tls_certificate_invalid /
          tls_pin_mismatch / tls_failed / connect_failed /
          timeout / http_error）。
    retryable: 再試行で直りうるか。証明書検証失敗は設定・証明書側の
          問題であり、再試行しても直らないためFalse。
    """

    def __init__(self, message: str, *, status: int = 0,
                 error: str = "", code: str = "http_error",
                 retryable: bool = False) -> None:
        super().__init__(message)
        self.status = status
        self.error = error
        self.code = code
        self.retryable = retryable


def _require_loopback(host: str) -> None:
    if host not in LOOPBACK_HOSTS:
        raise ValueError(
            "平文HTTPはlocalhost限定である。"
            f"loopback以外の平文宛先は拒否する: {host!r}。"
            "別ホスト間はuse_tls=True（証明書検証付きHTTPS）を使うこと。")


def normalize_cert_pin(value: str | None) -> str:
    """証明書指紋（SHA-256）の表記を正規化する。空なら空文字。

    コロン区切り・空白・大文字を許し、64hexでなければ拒否する
    （誤った指紋を黙って無効化しない）。
    """
    if not value:
        return ""
    pin = "".join(str(value).replace(":", "").split()).lower()
    if len(pin) != 64 or any(c not in "0123456789abcdef" for c in pin):
        raise ValueError(
            "pinned_cert_sha256 must be a SHA-256 fingerprint "
            "(64 hex chars, colons optional)")
    return pin


def build_client_ssl_context(*, ca_file: str | None = None,
                             client_cert_file: str | None = None,
                             client_key_file: str | None = None
                             ) -> ssl.SSLContext:
    """Edge側TLS文脈。検証は常時有効で、無効化する経路は置かない。

    ca_file未指定時はOS標準の信頼ストア（公開CA前提）。
    client証明書は cert/key 両方そろった場合だけ読み込む（mTLS）。
    ファイル欠落・形式不正はここで例外にし、平文へ落とさない。
    """
    if bool(client_cert_file) != bool(client_key_file):
        raise ValueError(
            "client_cert_file and client_key_file must be given together")
    context = ssl.create_default_context(cafile=ca_file)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.check_hostname = True
    context.verify_mode = ssl.CERT_REQUIRED
    if client_cert_file:
        context.load_cert_chain(certfile=client_cert_file,
                                keyfile=client_key_file)
    return context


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
        decision_reason=str(data.get("decision_reason", "") or ""),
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
                 nonce_fn: Callable[[], str] | None = None,
                 use_tls: bool = False,
                 ca_file: str | None = None,
                 pinned_cert_sha256: str | None = None,
                 client_cert_file: str | None = None,
                 client_key_file: str | None = None,
                 on_transport_failure: Callable[[dict], None] | None = None
                 ) -> None:
        if not use_tls:
            _require_loopback(host)
            if (ca_file or client_cert_file or client_key_file
                    or pinned_cert_sha256):
                raise ValueError(
                    "TLS options require use_tls=True")
        self._use_tls = bool(use_tls)
        self._pinned_cert_sha256 = normalize_cert_pin(
            pinned_cert_sha256)
        self._ssl_context = (
            build_client_ssl_context(
                ca_file=ca_file, client_cert_file=client_cert_file,
                client_key_file=client_key_file) if use_tls else None)
        self._on_transport_failure = on_transport_failure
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

    def handle_mechanical_confirmation(
            self, *, tenant_id: str, token: str, request_id: str,
            destination: str, text: str,
            now: float | None = None) -> WireInstruction:
        """固定事実の確認質問（定型文だけ）への機械署名面。

        integration.pinned_lane.MechanicalGatewayClient と同形。
        LLM・自由意志・上限予約を通らず、定型でない文面はCoreが
        拒否する。配送結果は ack outbox 経由で /v1/ack へ返す。
        """
        result = self._post("/v1/mechanical-confirmation",
                            tenant_id, token, {
                                "request_id": request_id,
                                "destination": destination,
                                "text": text,
                                "now": float(self._now_fn()
                                             if now is None else now),
                            })
        return instruction_from_dict(result["instruction"])

    def handle_ack(self, *, tenant_id: str, token: str, request_id: str,
                   ok: bool, status: str, attempts: int = 0,
                   now: float | None = None,
                   metadata: dict | None = None) -> dict:
        payload = {
            "request_id": request_id, "ok": bool(ok), "status": status,
            "attempts": int(attempts),
            "now": float(self._now_fn() if now is None else now),
        }
        if metadata is not None:
            # 影武者判断報告のメタデータだけ（本文・宛先・回答者なし）。
            payload["metadata"] = dict(metadata)
        return self._post("/v1/ack", tenant_id, token, payload)

    def send_ack(self, payload: dict) -> dict:
        """ack outboxのtransport面（client.ack.AckTransport）。"""
        return self.handle_ack(
            tenant_id=self._tenant_id, token=self._token,
            request_id=str(payload["request_id"]), ok=bool(payload["ok"]),
            status=str(payload["status"]),
            attempts=int(payload.get("attempts", 0)),
            now=payload.get("now"),
            metadata=payload.get("metadata"))

    def send_heartbeat(self, payload: dict) -> dict:
        """edge.observe.HeartbeatSenderのsenderとして渡せる形。"""
        return self._post("/v1/heartbeat", self._tenant_id, self._token, {
            "at": float(payload.get("at", self._now_fn())),
            "version": str(payload.get("version", "")),
            "metrics": dict(payload.get("metrics") or {}),
        })

    def fetch_customer_usage(self) -> dict:
        """顧客向け状態表示用の使用量集計をCoreから取得する。

        生成回数・文字起こし分と上限だけ。本文・内部原価は含まれない。
        到達不可は ConnectionError、認証等の4xxは TransportError。
        """
        result = self._post("/v1/usage", self._tenant_id, self._token, {})
        usage = result.get("usage")
        if not isinstance(usage, dict):
            raise TransportError("gateway usage response is malformed",
                                 code="bad_usage_response")
        return usage

    def report_transcription(self, *, request_id: str,
                             minutes: float) -> dict:
        """旧経路: 完了後計上。現行入口は事前予約3経路を使う。"""
        return self._post("/v1/transcription-usage",
                          self._tenant_id, self._token, {
                              "request_id": str(request_id),
                              "minutes": float(minutes),
                          })

    def reserve_transcription(self, *, request_id: str,
                              estimated_minutes: float) -> dict:
        """文字起こし開始前に推定分数で上限を予約する（冪等）。

        上限超過は QuotaExceededError（HTTP 429）で開始前に拒否され
        る。同じ request_id の再予約は二重予約にならず現在状態が
        返る。分数だけを送り、音声・本文は送らない。
        """
        return self._post("/v1/transcription-reserve",
                          self._tenant_id, self._token, {
                              "request_id": str(request_id),
                              "estimated_minutes": float(estimated_minutes),
                          })

    def settle_transcription(self, *, request_id: str,
                             minutes: float) -> dict:
        """完了時に実分数で精算する（差分返却・追加計上、冪等）。"""
        return self._post("/v1/transcription-settle",
                          self._tenant_id, self._token, {
                              "request_id": str(request_id),
                              "minutes": float(minutes),
                          })

    def release_transcription(self, *, request_id: str,
                              reason: str = "") -> dict:
        """失敗・撤回時に予約を解放する（計上なし、冪等）。"""
        return self._post("/v1/transcription-release",
                          self._tenant_id, self._token, {
                              "request_id": str(request_id),
                              "reason": str(reason)[:64],
                          })

    def health(self) -> bool:
        try:
            status, _ = self._request("GET", "/v1/health", None, {})
        except (ConnectionError, TransportError):
            return False
        return status == 200

    @property
    def use_tls(self) -> bool:
        return self._use_tls

    @property
    def pinned_cert_sha256(self) -> str:
        return self._pinned_cert_sha256

    def _record_failure(self, code: str, retryable: bool) -> None:
        if self._on_transport_failure is None:
            return
        try:
            self._on_transport_failure({
                "code": code, "retryable": bool(retryable),
                "at": float(self._now_fn()), "tls": self._use_tls})
        except Exception:
            pass  # 記録の失敗で配送経路を止めない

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
        # hostは証明書の名前（公開ドメイン）と一致させる。SNIと
        # 証明書検証はHTTPSConnectionがhostに対して行う。
        if self._use_tls:
            conn: http.client.HTTPConnection = \
                http.client.HTTPSConnection(
                    self._host, self._port, timeout=self._timeout,
                    context=self._ssl_context)
        else:
            conn = http.client.HTTPConnection(
                self._host, self._port, timeout=self._timeout)
        try:
            if self._use_tls:
                # ハンドシェイクを先に完了させ、指紋ピン留めを
                # トークン・本文を送る前に判定する。
                conn.connect()
                if self._pinned_cert_sha256:
                    der = conn.sock.getpeercert(binary_form=True)
                    actual = hashlib.sha256(der or b"").hexdigest()
                    if actual != self._pinned_cert_sha256:
                        self._record_failure("tls_pin_mismatch", False)
                        raise TransportError(
                            "gateway TLS certificate fingerprint "
                            "does not match the pinned value",
                            code="tls_pin_mismatch", retryable=False)
            conn.request(method, path, body=body, headers=all_headers)
            response = conn.getresponse()
            raw = response.read()
        except ssl.SSLCertVerificationError as exc:
            self._record_failure("tls_certificate_invalid", False)
            raise TransportError(
                "gateway TLS certificate verification failed",
                code="tls_certificate_invalid", retryable=False) from exc
        except ssl.SSLError as exc:
            self._record_failure("tls_failed", True)
            raise TransportError(
                f"gateway TLS failed: {type(exc).__name__}",
                code="tls_failed", retryable=True) from exc
        except TimeoutError as exc:
            self._record_failure("timeout", True)
            raise ConnectionError(
                "gateway unreachable: timeout") from exc
        except OSError as exc:
            self._record_failure("connect_failed", True)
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
           "build_client_ssl_context", "instruction_from_dict",
           "normalize_cert_pin"]
