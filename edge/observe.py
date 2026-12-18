"""edge.observe: heartbeat送信と権限preflight実行。

責務: 定期heartbeatの送信判定と、機能ごとの前提条件検査だけを行う。
送信経路そのものは注入されたsenderに委ね、ここでは実接続しない。
所有state: 最終送信時刻、直近のpreflight結果。
"""
from __future__ import annotations

import threading
from typing import Callable, Mapping

# 機能 → 必要な前提条件。不足した機能だけを無効化し、全体は止めない。
FEATURE_REQUIREMENTS: dict[str, tuple[str, ...]] = {
    "text_posting": ("bot_token_valid", "send_messages",
                     "target_channels_registered"),
    "vc_listening": ("vc_connect", "consent_role_exists",
                     "adult_role_exists", "transcription_quota"),
    "memory": ("sql_writable",),
    "core_generation": ("core_reachable", "tenant_token_valid"),
}

Checker = Callable[[], bool]


class HeartbeatSender:
    """間隔が来た時だけheartbeatを送る。時刻は呼び出し側が渡す。

    送信失敗時は指数backoff（interval→2倍→…→上限8×interval）
    で次回試行を遅らせる（第286波）。従来は失敗で最終送信時刻が
    進まず、常駐の短周期tick（5秒）がCore停止中も叩き続けて
    いた。成功でbackoffは解消し、通常間隔へ戻る。
    """

    _MAX_BACKOFF_MULTIPLIER = 8

    def __init__(self, tenant_id: str, sender: Callable[[dict], None],
                 interval_seconds: float = 60.0, version: str = "",
                 metrics: Callable[[], dict] | None = None) -> None:
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be positive")
        self._tenant_id = tenant_id
        self._sender = sender
        self._interval = interval_seconds
        self._version = version
        self._metrics = metrics or (lambda: {})
        self._last_sent_at: float | None = None
        self._failures = 0
        self._next_attempt_at: float | None = None
        self._lock = threading.Lock()

    def due(self, now: float) -> bool:
        with self._lock:
            if self._next_attempt_at is not None and \
                    now < self._next_attempt_at:
                return False
            return self._last_sent_at is None or \
                now - self._last_sent_at >= self._interval

    def tick(self, now: float) -> bool:
        """送信したらTrue。送信失敗は例外にせずbackoffして持ち越す。"""
        if not self.due(now):
            return False
        payload = {"tenant_id": self._tenant_id, "at": now,
                   "version": self._version,
                   "metrics": dict(self._metrics())}
        try:
            self._sender(payload)
        except Exception:
            with self._lock:
                self._failures += 1
                wait = self._interval * min(
                    self._MAX_BACKOFF_MULTIPLIER,
                    2 ** (self._failures - 1))
                self._next_attempt_at = float(now) + wait
            return False
        with self._lock:
            self._last_sent_at = now
            self._failures = 0
            self._next_attempt_at = None
        return True

    def status(self) -> dict:
        with self._lock:
            return {"last_sent_at": self._last_sent_at,
                    "consecutive_failures": self._failures,
                    "interval_seconds": self._interval,
                    "next_attempt_at": self._next_attempt_at}


class PermissionPreflight:
    """前提条件チェッカを実行し、使える機能・止める機能を判定する。

    チェッカが例外を投げた場合や未登録の場合は、成功扱いにせず
    不足として扱う（403を踏んでから気づく形にしない）。
    """

    def __init__(self, checkers: Mapping[str, Checker],
                 requirements: Mapping[str, tuple[str, ...]] | None = None
                 ) -> None:
        self._checkers = dict(checkers)
        self._requirements = dict(requirements or FEATURE_REQUIREMENTS)
        self._last: dict | None = None

    def run(self) -> dict:
        results: dict[str, bool] = {}
        needed = {name for names in self._requirements.values()
                  for name in names}
        for name in sorted(needed):
            checker = self._checkers.get(name)
            if checker is None:
                results[name] = False
                continue
            try:
                results[name] = bool(checker())
            except Exception:
                results[name] = False
        missing = sorted(name for name, ok in results.items() if not ok)
        disabled = sorted(
            feature for feature, names in self._requirements.items()
            if any(not results.get(name, False) for name in names))
        enabled = sorted(set(self._requirements) - set(disabled))
        self._last = {"ok": not missing, "checks": results,
                      "missing": missing, "enabled_features": enabled,
                      "disabled_features": disabled}
        return self._last

    def last_result(self) -> dict | None:
        return self._last
