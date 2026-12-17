"""edge.guard: チャンネル許可、頻度上限、連続制限、投稿前再検証。

責務: 候補の事前判定と、Core指示の投稿前再検証だけを行う。
送信も記憶参照もしない。同意状態は呼び出し側が照会結果を渡す
（他モジュール内部へ直接アクセスしないため）。
所有state: 上限カウンタ、連続投稿数、停止状態。
公開API: precheck(candidate, now) / verify(instruction, now, consent_ok)
         / note_human_activity(channel_id) / note_posted(channel_id, now)
         / restore_consecutive(mapping) / consecutive_snapshot()
         / set_kill_switch(on) / is_stopped()

連続投稿数は edge.activity_state が永続化の正本であり、起動時に
restore_consecutive で同じ値をここへ戻す（再起動で連続制限が
初期化されて自走投稿が再び通る経路を閉じる）。頻度上限の投稿
時刻列は永続化対象外であり、再起動後は空から数える。

連続制限の契約: 宛先あり（メンション／自分への返信への応答）は
連続制限の対象にしない。Core側の自由意志・沈黙一次判定が宛先ありを
連続上限で沈黙させないのと同一契約である。検知（prepare）が生成・
配送より先行するパイプラインでは、人間の発言によるリセットが投稿
より前にまとめて起きるため、配送直前再検証で連続数だけを見ると
宛先あり応答の可否が到着タイミングで変わってしまう。宛先なしの
自走投稿だけを連続制限で止め、宛先ありも含む全投稿は頻度上限
（max_posts_per_hour）とkill switchで止める。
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

    def restore_consecutive(self, mapping: dict[str, int]) -> None:
        """永続化済み連続投稿数を戻す（検証済みの値だけ）。

        書き手はadapterだけであり、起動時の復元と保存失敗時の
        巻き戻しの両方で、adapterの写しと同じ値へ寄せる。
        """
        with self._lock:
            for channel_id, count in mapping.items():
                if isinstance(count, bool) \
                        or not isinstance(count, int) or count < 0:
                    continue
                self._consecutive[channel_id] = count

    def consecutive_snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._consecutive)

    # --- 判定 ---------------------------------------------------------
    def _channel_verdict(self, channel_id: str, now: float,
                         addressed: bool = False) -> GuardVerdict:
        if self._stopped:
            return GuardVerdict(False, "kill_switch")
        if channel_id not in self._allowed:
            return GuardVerdict(False, "channel_not_allowed")
        times = self._post_times.get(channel_id, deque())
        while times and now - times[0] >= 3600:
            times.popleft()
        if len(times) >= self._max_per_hour:
            return GuardVerdict(False, "frequency_limit")
        if not addressed and \
                self._consecutive.get(channel_id, 0) >= self._max_consecutive:
            return GuardVerdict(False, "consecutive_limit")
        return GuardVerdict(True)

    def precheck(self, candidate: Candidate, now: float) -> GuardVerdict:
        with self._lock:
            return self._channel_verdict(
                candidate.channel_id, now,
                addressed=candidate.kind in ("mention", "reply"))

    def verify(self, instruction: Instruction, now: float,
               consent_ok: bool = True,
               addressed: bool = False) -> GuardVerdict:
        """Core指示の投稿前再検証。silence は常に許可する。

        addressed=True（メンション／返信への応答）は連続制限の
        対象外。kill switch・頻度上限・期限・同意は通常どおり閉じる。
        """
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
            return self._channel_verdict(instruction.channel_id, now,
                                         addressed=addressed)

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
