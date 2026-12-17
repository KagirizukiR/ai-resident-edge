"""edge.guard: チャンネル許可、頻度上限、連続制限、投稿前再検証。

責務: 候補の事前判定と、Core指示の投稿前再検証だけを行う。
送信も記憶参照もしない。同意状態は呼び出し側が照会結果を渡す
（他モジュール内部へ直接アクセスしないため）。
所有state: 上限カウンタ、連続投稿数、停止状態。
公開API: precheck(candidate, now) / verify(instruction, now, consent_ok)
         / note_human_activity(channel_id) / note_posted(channel_id, now)
         / set_kill_switch(on) / is_stopped()
"""
from __future__ import annotations

import threading
from collections import deque

from .contracts import Candidate, GuardVerdict, Instruction


class Guard:
    def __init__(self, allowed_channels: set[str],
                 max_posts_per_hour: int = 20,
                 max_consecutive: int = 2,
                 max_text_chars: int = 2000) -> None:
        self._allowed = set(allowed_channels)
        self._max_per_hour = max_posts_per_hour
        self._max_consecutive = max_consecutive
        self._max_text_chars = max_text_chars
        self._post_times: dict[str, deque[float]] = {}
        self._consecutive: dict[str, int] = {}
        self._stopped = False
        self._lock = threading.Lock()

    # --- 停止状態 -----------------------------------------------------
    def set_kill_switch(self, on: bool) -> None:
        with self._lock:
            self._stopped = bool(on)

    def is_stopped(self) -> bool:
        with self._lock:
            return self._stopped

    # --- 記録 ---------------------------------------------------------
    def note_human_activity(self, channel_id: str) -> None:
        """人間の発言で連続投稿カウントをリセットする。"""
        with self._lock:
            self._consecutive[channel_id] = 0

    def note_posted(self, channel_id: str, now: float) -> None:
        with self._lock:
            self._post_times.setdefault(channel_id, deque()).append(now)
            self._consecutive[channel_id] = \
                self._consecutive.get(channel_id, 0) + 1

    # --- 判定 ---------------------------------------------------------
    def _channel_verdict(self, channel_id: str, now: float) -> GuardVerdict:
        if self._stopped:
            return GuardVerdict(False, "kill_switch")
        if channel_id not in self._allowed:
            return GuardVerdict(False, "channel_not_allowed")
        times = self._post_times.get(channel_id, deque())
        while times and now - times[0] >= 3600:
            times.popleft()
        if len(times) >= self._max_per_hour:
            return GuardVerdict(False, "frequency_limit")
        if self._consecutive.get(channel_id, 0) >= self._max_consecutive:
            return GuardVerdict(False, "consecutive_limit")
        return GuardVerdict(True)

    def precheck(self, candidate: Candidate, now: float) -> GuardVerdict:
        with self._lock:
            return self._channel_verdict(candidate.channel_id, now)

    def verify(self, instruction: Instruction, now: float,
               consent_ok: bool = True) -> GuardVerdict:
        """Core指示の投稿前再検証。silence は常に許可する。"""
        if instruction.action == "silence":
            return GuardVerdict(True)
        if instruction.action not in ("post", "reply", "note"):
            return GuardVerdict(False, "unknown_action")
        if not instruction.idempotency_key:
            return GuardVerdict(False, "missing_idempotency_key")
        if now > instruction.expires_at:
            return GuardVerdict(False, "expired")
        if not instruction.text or len(instruction.text) > self._max_text_chars:
            return GuardVerdict(False, "text_length")
        if not consent_ok:
            return GuardVerdict(False, "consent_missing")
        with self._lock:
            return self._channel_verdict(instruction.channel_id, now)

    def verify_mechanical(self, instruction: Instruction, now: float,
                          consent_ok: bool = True) -> GuardVerdict:
        """機械定型文（固定事実の確認質問）専用の投稿前再検証。

        住人の発言ではないため頻度・連続制限の対象にしないが、
        kill switch・期限・同意・本文長は通常経路と同じく閉じる。
        宛先は許可チャンネルか本人DM（dm:<subject_id>）だけを許す。
        第三者申告の確認質問を公開チャンネルへ出さないための宛先契約。
        """
        if instruction.action not in ("post", "reply"):
            return GuardVerdict(False, "unknown_action")
        if not instruction.idempotency_key:
            return GuardVerdict(False, "missing_idempotency_key")
        if now > instruction.expires_at:
            return GuardVerdict(False, "expired")
        if not instruction.text or \
                len(instruction.text) > self._max_text_chars:
            return GuardVerdict(False, "text_length")
        if not consent_ok:
            return GuardVerdict(False, "consent_missing")
        with self._lock:
            if self._stopped:
                return GuardVerdict(False, "kill_switch")
            channel = instruction.channel_id
            if channel in self._allowed:
                return GuardVerdict(True)
            if channel.startswith("dm:") and len(channel) > 3:
                return GuardVerdict(True)
            return GuardVerdict(False, "channel_not_allowed")
