"""edge.customer_status: 顧客向け状態表示の提示経路（ローカルHTTP/JSON）。

責務: 稼働状態・使用量（生成回数／文字起こし分）・上限残・
kill switch状態を、本文・秘密値・内部原価なしでJSONとして返す
表示だけを持つ。状態の所有は各部品（guard／Core quota／voice等）で
あり、ここは入口が組み立てた集計辞書を顧客向けの形へ写して提示する。

安全側の規則:
- bindはloopback限定。loopback以外は起動拒否し、平文で外部へ
  状態を出さない（外部公開はこの経路の責務ではない）。
- 応答に含めるのは数値・状態コードだけ。会話本文・生成文・音声・
  トークン・推定円（内部原価）は入力集計にあっても写さない。
- 使用量が取れない（Core到達不可）時は available=False と理由コードで
  可視化し、0使用として偽らない。全体状態は degraded になる。
- GET /status.json と GET /healthz だけ。書き込み系は持たない
  （kill switchの操作等はファイル／運用手順側の責務）。

公開API: build_customer_status_payload(...) /
         CustomerStatusServer(payload_fn, host, port).start()/stop()
"""
from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable

LOOPBACK_HOSTS = {"127.0.0.1", "::1", "localhost"}


def _resource(used, reserved, limit) -> dict:
    used_f = float(used or 0)
    reserved_f = float(reserved or 0)
    limit_f = float(limit or 0)
    remaining = max(0.0, limit_f - used_f - reserved_f)
    return {
        "used": round(used_f, 4),
        "reserved": round(reserved_f, 4),
        "limit": round(limit_f, 4),
        "remaining": round(remaining, 4),
        "exhausted": remaining <= 0,
    }


def build_customer_status_payload(*, tenant_id: str, at: float,
                                  operating: dict,
                                  kill_switch_stopped: bool,
                                  usage: dict | None,
                                  usage_error: str = "",
                                  consent: dict | None = None,
                                  delivery: dict | None = None) -> dict:
    """顧客向け状態を組み立てる。本文・秘密・内部原価は写さない。

    usage は Core quota の集計（generations / transcribe_minutes /
    reserved_* / limits）。estimated_yen 等の内部指標は捨てる。
    """
    reasons: list[str] = []
    if kill_switch_stopped:
        reasons.append("kill_switch")
    if not operating.get("core_health", False):
        reasons.append("core_unreachable")
    if operating.get("egress_mode") == "mock":
        reasons.append("egress_mock")
    if operating.get("egress_mode") == "shadow":
        reasons.append("egress_shadow")
    if usage is None:
        reasons.append("usage_unavailable")
    if kill_switch_stopped:
        overall = "stopped"
    elif reasons:
        overall = "degraded"
    else:
        overall = "running"

    if usage is None:
        usage_payload: dict = {"available": False,
                               "error": usage_error or "unavailable"}
    else:
        limits = usage.get("limits") or {}
        usage_payload = {
            "available": True,
            "generations": _resource(
                usage.get("generations"), usage.get("reserved_generations"),
                limits.get("generations_per_month")),
            "transcribe_minutes": _resource(
                usage.get("transcribe_minutes"),
                usage.get("reserved_transcribe_minutes"),
                limits.get("transcribe_minutes_per_month")),
        }
        if usage_payload["generations"]["exhausted"] or \
                usage_payload["transcribe_minutes"]["exhausted"]:
            if overall == "running":
                overall = "limited"
            reasons.append("quota_exhausted")

    return {
        "tenant_id": str(tenant_id),
        "at": float(at),
        "overall": overall,
        "reasons": reasons,
        "operating": {
            "started": bool(operating.get("started", False)),
            "egress_mode": str(operating.get("egress_mode", "")),
            "egress_fallback_reason": str(
                operating.get("egress_fallback_reason", "")),
            "core_health": bool(operating.get("core_health", False)),
            "voice_enabled": bool(operating.get("voice_enabled", False)),
            "voice_disabled_reason": str(
                operating.get("voice_disabled_reason", "")),
            "voice_transcribed": int(
                operating.get("voice_transcribed", 0)),
            "voice_quarantined": int(
                operating.get("voice_quarantined", 0)),
            # 文字起こし事前予約の件数（予約・精算・解放・上限拒否）。
            # 使用量のused/reserved/remainingはusage側が正本である。
            "voice_metering_reserved": int(
                operating.get("voice_metering_reserved", 0)),
            "voice_metering_settled": int(
                operating.get("voice_metering_settled", 0)),
            "voice_metering_released": int(
                operating.get("voice_metering_released", 0)),
            "voice_metering_rejected": int(
                operating.get("voice_metering_rejected", 0)),
        },
        "kill_switch": {"stopped": bool(kill_switch_stopped)},
        "usage": usage_payload,
        "consent": {
            "guide_enabled": bool((consent or {}).get("guide_enabled",
                                                      False)),
            "guide_disabled_reason": str(
                (consent or {}).get("guide_disabled_reason", "")),
            "granted": int((consent or {}).get("granted", 0)),
            "revoked": int((consent or {}).get("revoked", 0)),
            "rejected_adult": int(
                (consent or {}).get("rejected_adult", 0)),
        },
        "delivery": {
            "adapter_pending": int((delivery or {}).get(
                "adapter_pending", 0)),
            "ack_pending": int((delivery or {}).get("ack_pending", 0)),
            "egress_pending": int((delivery or {}).get(
                "egress_pending", 0)),
        },
    }


class CustomerStatusServer:
    """loopback限定の状態表示HTTPサーバ。読み取り専用。"""

    def __init__(self, payload_fn: Callable[[], dict], *,
                 host: str = "127.0.0.1", port: int = 0) -> None:
        if host not in LOOPBACK_HOSTS:
            raise ValueError(
                "customer status server is loopback-only; "
                f"refusing non-loopback bind: {host!r}")
        if not 0 <= int(port) <= 65535:
            raise ValueError(f"invalid status port: {port!r}")
        self._payload_fn = payload_fn
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):  # アクセスログは残さない
                pass

            def do_GET(self):
                if self.path == "/healthz":
                    outer._respond(self, 200, {"ok": True})
                elif self.path == "/status.json":
                    try:
                        payload = outer._payload_fn()
                    except Exception as exc:  # 表示失敗も可視化する
                        outer._respond(self, 503, {
                            "ok": False,
                            "error": type(exc).__name__,
                            "at": time.time()})
                        return
                    outer._respond(self, 200, payload)
                else:
                    outer._respond(self, 404, {"error": "not_found"})

            def do_POST(self):
                outer._respond(self, 405, {"error": "read_only"})

        class _Server(ThreadingHTTPServer):
            daemon_threads = True

        self._httpd = _Server((host, int(port)), Handler)
        self._thread: threading.Thread | None = None

    @property
    def host(self) -> str:
        return str(self._httpd.server_address[0])

    @property
    def port(self) -> int:
        return int(self._httpd.server_address[1])

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}/status.json"

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._httpd.serve_forever, name="customer-status",
            daemon=True)
        self._thread.start()

    def stop(self) -> None:
        if self._thread is None:
            self._httpd.server_close()
            return
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=5.0)
        self._thread = None

    @staticmethod
    def _respond(handler: BaseHTTPRequestHandler, status: int,
                 payload: dict) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        handler.send_response(status)
        handler.send_header("Content-Type", "application/json")
        handler.send_header("Content-Length", str(len(body)))
        handler.send_header("Cache-Control", "no-store")
        handler.end_headers()
        handler.wfile.write(body)
