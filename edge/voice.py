"""edge.voice: VC同意パイプラインの雛形。実音声接続・実文字起こしはしない。

責務: 発話区間（セグメント）を受け取り、同意ロールと同意記録の
両方がある話者だけを文字起こし対象にし、文字起こし要求の形まで作る。
同意判定は注入された consent_checker（edge.consent の公開API）で行い、
このモジュールは同意記録の内部へ直接アクセスしない。

安全側の規則:
- 同意ロール未付与、同意記録なし、18歳以上確認なし、対象外
  チャンネル、長すぎる区間は、すべて隔離・削除する。
- 同意は区間全体を覆っていなければならない。区間開始後に得た
  同意で開始前の音声を遡って対象にせず、区間中に撤回して
  再同意した場合も撤回中の音声を含むため隔離・削除する。
  区間終了後・要求作成直前の撤回も再照会で捕まえる。
- 複数話者の区間は、相手が同意者でも分離できないため区間ごと
  隔離・削除する。同意者の分だけ拾うことはしない。
- 音声は保存しない。受け取った音声バッファ（bytearray）は、
  隔離時はその場でゼロ上書きし、受理時も文字起こし要求が
  consume() で取り出してゼロ上書きする。パイプライン内部に
  音声も文字起こし結果も保持しない。
- 要求作成の直前に同意を再照会し、処理中の撤回を捕まえる。
所有state: 隔離ログ（メタデータのみ。音声・本文は持たない）と件数。
"""
from __future__ import annotations

import math
import threading
from dataclasses import dataclass, field
from typing import Callable

VOICE_CONSENT_SCOPE = "voice_transcription"

# (user_id, scope, at, through) -> 同意中か。at=None は現在、at指定時は
# その時点で同意中だったか、through指定時は区間 [at, through) の間
# ずっと同意が続いていたか。edge.consent.ConsentStore.is_consented 相当。
ConsentChecker = Callable[[str, str, "float | None", "float | None"], bool]


def _wipe(buffer: bytearray) -> None:
    for i in range(len(buffer)):
        buffer[i] = 0


@dataclass
class VoiceSegment:
    """VCから切り出された発話区間。音声はメモリ上の一時バッファだけ。"""

    segment_id: str
    channel_id: str
    speaker_id: str
    started_at: float
    duration_seconds: float
    audio: bytearray = field(default_factory=bytearray, repr=False)
    speaker_roles: frozenset[str] = frozenset()
    adult_confirmed: bool = False
    # 同区間に混入した他の話者。空でなければ分離不能として扱う。
    overlapping_speaker_ids: tuple[str, ...] = ()

    def wipe_audio(self) -> None:
        _wipe(self.audio)


@dataclass
class TranscriptionRequest:
    """文字起こし事業者へ送る要求の形。音声は consume() で一度だけ取り出す。"""

    request_id: str
    channel_id: str
    speaker_id: str
    started_at: float
    duration_seconds: float
    consent_scope: str = VOICE_CONSENT_SCOPE
    language: str = "ja"
    _audio: bytearray = field(default_factory=bytearray, repr=False)
    _consumed: bool = field(default=False, repr=False)

    def consume_audio(self) -> bytes:
        """音声を取り出してバッファをゼロ上書きする。再取得はできない。"""
        if self._consumed:
            raise RuntimeError("audio already consumed and wiped")
        self._consumed = True
        data = bytes(self._audio)
        _wipe(self._audio)
        return data

    def discard(self) -> None:
        """送信せず破棄する場合。音声をゼロ上書きして閉じる。"""
        self._consumed = True
        _wipe(self._audio)


@dataclass(frozen=True)
class VoiceResult:
    status: str  # "accepted" | "quarantined_deleted"
    reason: str = ""
    request: TranscriptionRequest | None = None


@dataclass(frozen=True)
class QuarantineRecord:
    """隔離ログ。メタデータのみで音声・本文を持たない。"""

    segment_id: str
    channel_id: str
    speaker_id: str
    reason: str
    at: float
    audio_bytes: int


class VoicePipeline:
    def __init__(self, consent_checker: ConsentChecker, *,
                 consent_role_id: str,
                 allowed_channels: set[str] | None = None,
                 max_duration_seconds: float = 120.0,
                 scope: str = VOICE_CONSENT_SCOPE) -> None:
        if not consent_role_id:
            raise ValueError("consent_role_id is required")
        self._consent_checker = consent_checker
        self._consent_role_id = consent_role_id
        self._allowed_channels = (set(allowed_channels)
                                  if allowed_channels is not None else None)
        self._max_duration = float(max_duration_seconds)
        self._scope = scope
        self._lock = threading.Lock()
        self._quarantine: list[QuarantineRecord] = []
        self._accepted_count = 0

    def process(self, segment: VoiceSegment, now: float) -> VoiceResult:
        reason = self._reject_reason(segment)
        if reason:
            return self._quarantine_segment(segment, reason, now)
        # 要求作成の直前に現在の同意を再照会する（区間中・処理中の
        # 撤回対策）。開始時点で同意していても、今撤回されていれば落とす。
        if not self._consent_checker(segment.speaker_id, self._scope,
                                     None, None):
            return self._quarantine_segment(
                segment, "consent_revoked_during_processing", now)
        request = TranscriptionRequest(
            request_id=segment.segment_id,
            channel_id=segment.channel_id,
            speaker_id=segment.speaker_id,
            started_at=segment.started_at,
            duration_seconds=segment.duration_seconds,
            consent_scope=self._scope,
            _audio=segment.audio,
        )
        with self._lock:
            self._accepted_count += 1
        return VoiceResult("accepted", "", request)

    def _reject_reason(self, segment: VoiceSegment) -> str:
        if self._allowed_channels is not None \
                and segment.channel_id not in self._allowed_channels:
            return "channel_not_allowed"
        if not math.isfinite(segment.started_at) \
                or not math.isfinite(segment.duration_seconds):
            return "invalid_segment"
        if segment.duration_seconds <= 0 or not segment.audio:
            return "empty_segment"
        if segment.duration_seconds > self._max_duration:
            return "segment_too_long"
        if segment.overlapping_speaker_ids:
            # 複数話者の区間は分離せず区間ごと落とす。相手が同意者でも
            # 同じであり、同意者の分だけ拾うことはしない。
            return "overlapping_speakers"
        if not segment.adult_confirmed:
            return "adult_not_confirmed"
        if self._consent_role_id not in segment.speaker_roles:
            return "consent_role_missing"
        segment_end = segment.started_at + segment.duration_seconds
        if not self._consent_checker(segment.speaker_id, self._scope,
                                     segment.started_at, segment_end):
            # 区間全体が同意で覆われていない。今同意していても、
            # 開始前の音声や撤回中の音声を遡って対象にしない。
            if self._consent_checker(segment.speaker_id, self._scope,
                                     None, None):
                return "consent_not_active_for_segment"
            return "consent_record_missing"
        return ""

    def _quarantine_segment(self, segment: VoiceSegment, reason: str,
                            now: float) -> VoiceResult:
        audio_bytes = len(segment.audio)
        segment.wipe_audio()  # 隔離と同時に音声を消す。保存しない。
        with self._lock:
            self._quarantine.append(QuarantineRecord(
                segment_id=segment.segment_id,
                channel_id=segment.channel_id,
                speaker_id=segment.speaker_id,
                reason=reason,
                at=float(now),
                audio_bytes=audio_bytes))
        return VoiceResult("quarantined_deleted", reason)

    def quarantine_log(self) -> list[QuarantineRecord]:
        with self._lock:
            return list(self._quarantine)

    def purge_quarantine_log(self, now: float,
                             retention_seconds: float = 90 * 86400.0) -> int:
        cutoff = float(now) - float(retention_seconds)
        with self._lock:
            before = len(self._quarantine)
            self._quarantine = [r for r in self._quarantine
                                if r.at >= cutoff]
            return before - len(self._quarantine)

    def stats(self) -> dict:
        with self._lock:
            return {"accepted": self._accepted_count,
                    "quarantined": len(self._quarantine)}
