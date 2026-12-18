"""edge.customer_status: 顧客向け状態表示の提示経路（ローカルHTTP/JSON）。

責務: 稼働状態・使用量（生成回数／文字起こし分）・上限残と接近警告・
停止状態（Edge kill switch／Core緊急停止・契約状態）・heartbeat
（Edge送信側／Core受信側）・同意の現在件数を、本文・秘密値・
内部原価・user_idなしでJSONとして返す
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


_HEARTBEAT_STATES = {"ok", "degraded", "critical", "unknown"}
_STOP_STATES = {"stopped", "resumed", "none", "unknown"}
_REASON_CATEGORIES = {"safety", "security", "service", "maintenance",
                      "other"}
_CATEGORY_LABELS = {
    "safety": "安全確認のため", "security": "セキュリティ確認のため",
    "service": "サービス側の不具合対応のため",
    "maintenance": "緊急メンテナンスのため",
    "other": "運営上の理由により", None: "運営上の理由により"}


def build_customer_notice(state: str,
                          reason_category: str | None = None) -> dict | None:
    """状態からDiscord内表示に貼れる顧客向け短文を生成する（送信しない）。

    stopped / resumed / unknown の3種だけ。復旧時刻の約束・誇張は
    含めない。none（停止歴なし）では知らせを出さない。
    """
    if state == "none":
        return None
    label = _CATEGORY_LABELS.get(reason_category,
                                 _CATEGORY_LABELS[None])
    if state == "stopped":
        text = (f"現在、{label}応答を一時停止しています。"
                "再開の見通しが立ち次第、あらためてお知らせします。")
    elif state == "resumed":
        text = ("一時停止していた応答を再開しました。"
                "停止中に届いた内容への応答は行われていない場合が"
                "あります。")
    elif state == "unknown":
        text = ("現在、状態を確認できていません。"
                "応答が遅れたり、行われなかったりする場合があります。"
                "確認でき次第、あらためてお知らせします。")
    else:
        raise ValueError(f"unknown notice state: {state!r}")
    return {"state": state, "text": text}
_CONTRACT_STATES = {"active", "suspended", "terminated", "unknown"}
QUOTA_WARNING_RATIO = 0.8


def _num(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _heartbeat_payload(*, at: float, edge: dict | None,
                       core: dict | None) -> tuple[dict, list[str]]:
    """Edge送信・Core受信のheartbeatを状態コードと経過だけへ写す。

    metrics・version等の内部値は入力にあっても写さない。未送信・
    未受信は unknown として可視化し、正常と偽らない（ただし起動
    直後の猶予として全体状態の理由にはしない）。送信失敗・陳腐化・
    Core側degraded/criticalだけを理由にする。
    """
    reasons: list[str] = []
    edge = edge or {}
    last_sent = _num(edge.get("last_sent_at"))
    interval = _num(edge.get("interval_seconds")) or 60.0
    failures = int(edge.get("consecutive_failures") or 0)
    if last_sent is None:
        edge_state, edge_age = "unknown", None
    else:
        edge_age = round(max(0.0, at - last_sent), 3)
        edge_state = "stale" if edge_age > max(180.0, 3.0 * interval) \
            else "ok"
    if failures > 0:
        edge_state = "failing"
        reasons.append("heartbeat_failing")
    elif edge_state == "stale":
        reasons.append("heartbeat_stale")
    core = core or {}
    core_state = str(core.get("status", "unknown"))
    if core_state not in _HEARTBEAT_STATES:
        core_state = "unknown"
    if core_state in ("degraded", "critical"):
        reasons.append(f"heartbeat_{core_state}")
    core_age = _num(core.get("age_seconds"))
    missed = core.get("missed_intervals")
    return {
        "edge": {"state": edge_state, "last_sent_at": last_sent,
                 "age_seconds": edge_age,
                 "consecutive_failures": failures,
                 "interval_seconds": interval},
        "core": {"state": core_state,
                 "age_seconds": (round(core_age, 3)
                                 if core_age is not None else None),
                 "missed_intervals": (int(missed)
                                      if isinstance(missed, (int, float))
                                      else None)},
    }, reasons


def build_customer_status_payload(*, tenant_id: str, at: float,
                                  operating: dict,
                                  kill_switch_stopped: bool,
                                  usage: dict | None,
                                  usage_error: str = "",
                                  consent: dict | None = None,
                                  delivery: dict | None = None,
                                  heartbeat_edge: dict | None = None
                                  ) -> dict:
    """顧客向け状態を組み立てる。本文・秘密・内部原価は写さない。

    usage は Core quota の集計（generations / transcribe_minutes /
    reserved_* / limits）と Core側状態（core.emergency_stopped /
    contract_status / heartbeat）。estimated_yen 等の内部指標と
    heartbeat metrics は捨てる。状態文字列は列挙へ丸める。
    """
    core_state = (usage or {}).get("core") or {}
    core_stopped = core_state.get("emergency_stopped")
    core_stopped = bool(core_stopped) \
        if isinstance(core_stopped, bool) else None
    contract = str(core_state.get("contract_status", "unknown"))
    if contract not in _CONTRACT_STATES:
        contract = "unknown"
    # 緊急停止の状態・理由カテゴリだけを写す（運用者・理由コードは
    # Core側でも顧客向けへ出さない。到達不可は unknown）。
    stop_info = core_state.get("emergency_stop") or {}
    stop_state = str(stop_info.get("state", "unknown"))
    if usage is None or stop_state not in _STOP_STATES:
        stop_state = "unknown" if usage is None else "none"
    if core_stopped:
        stop_state = "stopped"
    reason_category = stop_info.get("reason_category")
    if reason_category not in _REASON_CATEGORIES:
        reason_category = None
    heartbeat, heartbeat_reasons = _heartbeat_payload(
        at=float(at), edge=heartbeat_edge,
        core=core_state.get("heartbeat"))

    reasons: list[str] = []
    if kill_switch_stopped:
        reasons.append("kill_switch")
    if core_stopped:
        reasons.append("core_emergency_stop")
    if contract in ("suspended", "terminated"):
        reasons.append(f"contract_{contract}")
    if not operating.get("core_health", False):
        reasons.append("core_unreachable")
    if operating.get("egress_mode") == "mock":
        reasons.append("egress_mock")
    if operating.get("egress_mode") == "shadow":
        reasons.append("egress_shadow")
    reasons.extend(heartbeat_reasons)
    if usage is None:
        reasons.append("usage_unavailable")
    stopped = bool(kill_switch_stopped or core_stopped
                   or contract in ("suspended", "terminated"))
    if stopped:
        overall = "stopped"
    elif reasons:
        overall = "degraded"
    else:
        overall = "running"

    if usage is None:
        usage_payload: dict = {"available": False,
                               "error": usage_error or "unavailable",
                               "warning": False}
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
        warning = False
        for resource in (usage_payload["generations"],
                         usage_payload["transcribe_minutes"]):
            if resource["limit"] > 0:
                ratio = (resource["used"] + resource["reserved"]) \
                    / resource["limit"]
                resource["ratio"] = round(ratio, 4)
                if not resource["exhausted"] \
                        and ratio >= QUOTA_WARNING_RATIO:
                    warning = True
            else:
                resource["ratio"] = None
        usage_payload["warning"] = warning
        if usage_payload["generations"]["exhausted"] or \
                usage_payload["transcribe_minutes"]["exhausted"]:
            if overall == "running":
                overall = "limited"
            reasons.append("quota_exhausted")
        elif warning:
            if overall == "running":
                overall = "limited"
            reasons.append("quota_warning")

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
        "stop": {
            "stopped": stopped,
            "kill_switch": bool(kill_switch_stopped),
            # Core到達不可・旧Coreでは None（不明）。停止なしと偽らない。
            "core_emergency_stopped": core_stopped,
            "contract_status": contract,
            "core_emergency_stop_state": stop_state,
            "reason_category": reason_category
            if stop_state in ("stopped", "resumed") else None,
            "since": _num(stop_info.get("since"))
            if stop_state == "stopped" else None,
            "cleared_at": _num(stop_info.get("cleared_at"))
            if stop_state == "resumed" else None,
        },
        # 顧客向け知らせ短文（機械生成、送信はしない）。
        "notice": build_customer_notice(stop_state, reason_category),
        "heartbeat": heartbeat,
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
            # 台帳の最新記録による現在件数（再起動後も正しい）。
            "current_granted": int(
                (consent or {}).get("current_granted", 0)),
            "current_revoked": int(
                (consent or {}).get("current_revoked", 0)),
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

            def _read_only(self):
                outer._respond(self, 405, {"error": "read_only"})

            do_POST = _read_only
            do_PUT = _read_only
            do_PATCH = _read_only
            do_DELETE = _read_only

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
