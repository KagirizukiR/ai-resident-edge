"""edge.guard: チャンネル許可、頻度上限、連続制限、投稿前再検証。

責務: 候補の事前判定と、Core指示の投稿前再検証だけを行う。
送信も記憶参照もしない。同意状態は呼び出し側が照会結果を渡す
（他モジュール内部へ直接アクセスしないため）。
所有state: 上限カウンタ、連続投稿数、停止状態。
公開API: precheck(candidate, now) / verify(instruction, now, consent_ok)
         / note_human_activity(channel_id)
         / note_posted(channel_id, now, delivery_key=None)
         / restore_consecutive(mapping) / consecutive_snapshot()
         / restore_post_times(mapping) / add_post_time(...)
         / post_times_snapshot() / set_post_time_sinks(...)
         / set_kill_switch(on) / is_stopped()

連続投稿数と頻度上限の投稿時刻列は edge.activity_state が永続化の
正本であり、起動時に restore_consecutive / restore_post_times で
同じ値をここへ戻す（再起動で連続制限・頻度上限が初期化されて
投稿が再び通る経路を閉じる）。note_posted は注入された sink 経由で
投稿時刻をその場で永続化する（sink未注入の単体利用ではメモリのみ）。
同じ冪等キーの配送は頻度・連続とも二重に数えない。窓外（1時間
以上前）の時刻は判定時に機械的に落とし、未来へ大きくずれた時刻は
許容幅（300秒）に入るまで数えない（時計異常で上限を捏造しない）。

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

import math
import threading
from collections import deque
from typing import Callable

from .contracts import Candidate, GuardVerdict, Instruction

# 頻度上限の窓と、未来時刻の許容幅（活動時刻の許容幅と同値）。
POST_TIME_WINDOW_SECONDS = 3600.0
FUTURE_POST_TIME_TOLERANCE_SECONDS = 300.0

# 投稿時刻の永続化受け口。(channel_id, posted_at, delivery_key)
PostTimeSink = Callable[[str, float, "str | None"], object]
# 窓外時刻の永続化側削除受け口。(channel_id, cutoff)
PostTimePruneSink = Callable[[str, float], object]
# 永続化失敗の通知受け口。メタデータ dict だけを渡す（本文なし）。
PostTimeErrorSink = Callable[[dict], None]


class Guard:
    def __init__(self, allowed_channels: set[str],
                 max_posts_per_hour: int = 20,
                 max_consecutive: int = 2,
                 max_text_chars: int = 2000,
                 post_time_sink: PostTimeSink | None = None,
                 post_time_prune_sink: PostTimePruneSink | None = None,
                 post_time_error_sink: PostTimeErrorSink | None = None
                 ) -> None:
        self._allowed = set(allowed_channels)
        self._max_per_hour = max_posts_per_hour
        self._max_consecutive = max_consecutive
        self._max_text_chars = max_text_chars
        self._post_times: dict[str, deque[float]] = {}
        # 冪等キー -> (channel_id, posted_at)。同じ配送の二重計上防止。
        self._post_time_keys: dict[str, tuple[str, float]] = {}
        self._consecutive: dict[str, int] = {}
        self._stopped = False
        self._lock = threading.Lock()
        self._post_time_sink = post_time_sink
        self._post_time_prune_sink = post_time_prune_sink
        self._post_time_error_sink = post_time_error_sink

    @property
    def has_post_time_sink(self) -> bool:
        return self._post_time_sink is not None

    def set_post_time_sinks(
            self, sink: PostTimeSink,
            prune_sink: PostTimePruneSink | None = None,
            error_sink: PostTimeErrorSink | None = None) -> None:
        """投稿時刻の永続化受け口を配線する（adapter起動時）。"""
        with self._lock:
            self._post_time_sink = sink
            self._post_time_prune_sink = prune_sink
            self._post_time_error_sink = error_sink

    def _report_persist_error(self, channel_id: str,
                              error: Exception) -> None:
        if self._post_time_error_sink is not None:
            try:
                self._post_time_error_sink({
                    "event": "edge.post_times.save_failed",
                    "channel_id": channel_id,
                    "reason": type(error).__name__})
            except Exception:
                pass  # ログ失敗で判定の閉じ方を変えない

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

    def _append_post_time_locked(self, channel_id: str, now: float,
                                 delivery_key: str | None) -> bool:
        if delivery_key:
            if delivery_key in self._post_time_keys:
                return False
            self._post_time_keys[delivery_key] = (channel_id, now)
        times = self._post_times.setdefault(channel_id, deque())
        times.append(now)
        # 復元・照合で古い時刻が後から入っても昇順を保つ。
        if len(times) > 1 and times[-2] > now:
            self._post_times[channel_id] = deque(sorted(times))
        return True

    def note_posted(self, channel_id: str, now: float,
                    delivery_key: str | None = None) -> bool:
        """配送成立を頻度・連続へ数え、投稿時刻を永続化する。

        同じ冪等キーは二重に数えない（False）。永続化に失敗しても
        メモリの写しは進めたまま error sink へ明示する（配送は
        取り消せないため。adapter経由の配送は計上マーク照合で
        再起動後に補正される）。
        """
        with self._lock:
            if not self._append_post_time_locked(
                    channel_id, now, delivery_key):
                return False
            self._consecutive[channel_id] = \
                self._consecutive.get(channel_id, 0) + 1
            sink = self._post_time_sink
        if sink is not None:
            try:
                sink(channel_id, now, delivery_key)
            except Exception as error:
                self._report_persist_error(channel_id, error)
        return True

    def add_post_time(self, channel_id: str, posted_at: float,
                      delivery_key: str | None = None) -> bool:
        """頻度の投稿時刻だけを戻す（照合補正用。連続数は触らない）。

        永続化側へは書かない（照合トランザクションで保存済み）。
        同じ冪等キーは二重に入れない。
        """
        with self._lock:
            return self._append_post_time_locked(
                channel_id, posted_at, delivery_key)

    def restore_post_times(
            self, mapping: dict[str, list[tuple[str | None, float]]]
            ) -> None:
        """永続化済み投稿時刻列を戻す（検証済みの値だけ）。

        書き手はadapterだけであり、起動時の復元で使う。型・範囲が
        壊れた値はここでも機械的に落とす。
        """
        with self._lock:
            for channel_id, entries in mapping.items():
                if not isinstance(channel_id, str) or not channel_id:
                    continue
                for delivery_key, posted_at in entries:
                    if isinstance(posted_at, bool) or not isinstance(
                            posted_at, (int, float)):
                        continue
                    posted = float(posted_at)
                    if not math.isfinite(posted) or posted <= 0.0:
                        continue
                    key = delivery_key if isinstance(
                        delivery_key, str) and delivery_key else None
                    self._append_post_time_locked(
                        channel_id, posted, key)

    def post_times_snapshot(self) -> dict[str, list[float]]:
        with self._lock:
            return {channel_id: list(times)
                    for channel_id, times
                    in sorted(self._post_times.items()) if times}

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
        dropped = 0
        while times and now - times[0] >= POST_TIME_WINDOW_SECONDS:
            expired = times.popleft()
            dropped += 1
            # 窓外になったキーは忘れる（同じキーの再配送はegress
            # 冪等で止まるため、頻度で数え直す必要はない）。
            for key, (key_channel, key_posted) in list(
                    self._post_time_keys.items()):
                if key_channel == channel_id and key_posted == expired:
                    del self._post_time_keys[key]
                    break
        if dropped and self._post_time_prune_sink is not None:
            try:
                self._post_time_prune_sink(
                    channel_id, now - POST_TIME_WINDOW_SECONDS)
            except Exception as error:
                self._report_persist_error(channel_id, error)
        # 未来へ大きくずれた時刻は許容幅に入るまで数えない。
        in_window = sum(
            1 for posted in times
            if posted <= now + FUTURE_POST_TIME_TOLERANCE_SECONDS)
        if in_window >= self._max_per_hour:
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
