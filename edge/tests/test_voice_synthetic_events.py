"""VC同意の合成イベント試験。

実音声・実Discordは使わない。同意取得・撤回・再同意、ロール付与・
剥奪、複数話者、未成年、対象外チャンネル、区間境界を合成イベントの
列として流し、同意パイプラインの判定表を固定する。

原則: 同意記録・同意ロール・18歳以上確認・対象チャンネルの全てが
揃い、同意が発話区間全体を覆い、要求作成時点でも撤回されて
いない区間だけが文字起こし対象になる。それ以外は隔離・削除され、
音声バッファはゼロ上書きされる。
"""
import math
import unittest

from edge.consent import ConsentStore
from edge.voice import VOICE_CONSENT_SCOPE, VoicePipeline, VoiceSegment

ROLE = "role-consent"
T0 = 1_700_000_000.0
AUDIO = b"SYNTHETIC-AUDIO"


class SyntheticVc:
    """合成イベント列を受けて同意・ロール・成人確認の状態を進める。"""

    def __init__(self):
        self.consent = ConsentStore()
        self.roles: dict[str, set[str]] = {}
        self.adult: set[str] = set()
        self.pipeline = VoicePipeline(
            self.consent.is_consented, consent_role_id=ROLE,
            allowed_channels={"vc1"}, max_duration_seconds=120.0)
        self._seq = 0

    def apply(self, event: str, user_id: str, at: float,
              scope: str = VOICE_CONSENT_SCOPE) -> None:
        if event == "consent_grant":
            self.consent.grant(user_id, scope, at)
        elif event == "consent_revoke":
            self.consent.revoke(user_id, scope, at)
        elif event == "role_grant":
            self.roles.setdefault(user_id, set()).add(ROLE)
        elif event == "role_revoke":
            self.roles.setdefault(user_id, set()).discard(ROLE)
        elif event == "adult_confirm":
            self.adult.add(user_id)
        elif event == "adult_unconfirm":
            self.adult.discard(user_id)
        else:
            raise ValueError(event)

    def ready(self, user_id: str, at: float) -> None:
        """同意・ロール・成人確認を揃えた状態にする。"""
        self.apply("consent_grant", user_id, at)
        self.apply("role_grant", user_id, at)
        self.apply("adult_confirm", user_id, at)

    def speak(self, user_id: str, started_at: float, *,
              duration: float = 5.0, channel_id: str = "vc1",
              overlapping: tuple[str, ...] = (),
              audio: bytes = AUDIO, process_at: float | None = None):
        self._seq += 1
        segment = VoiceSegment(
            segment_id=f"seg-{self._seq}", channel_id=channel_id,
            speaker_id=user_id, started_at=started_at,
            duration_seconds=duration, audio=bytearray(audio),
            speaker_roles=frozenset(self.roles.get(user_id, ())),
            adult_confirmed=user_id in self.adult,
            overlapping_speaker_ids=overlapping)
        result = self.pipeline.process(
            segment,
            process_at if process_at is not None
            else started_at + duration)
        return segment, result


class TestConsentLifecycleEvents(unittest.TestCase):
    def test_grant_revoke_regrant_sequence(self):
        vc = SyntheticVc()
        # 同意なしでは対象外。
        vc.apply("role_grant", "u1", T0)
        vc.apply("adult_confirm", "u1", T0)
        _seg, result = vc.speak("u1", T0 + 10)
        self.assertEqual(result.reason, "consent_record_missing")
        # 同意取得後の区間は対象になる。
        vc.apply("consent_grant", "u1", T0 + 20)
        _seg, result = vc.speak("u1", T0 + 30)
        self.assertEqual(result.status, "accepted")
        result.request.discard()
        # 撤回後の区間は対象外に戻る。
        vc.apply("consent_revoke", "u1", T0 + 40)
        _seg, result = vc.speak("u1", T0 + 50)
        self.assertEqual(result.reason, "consent_record_missing")
        # 再同意後の区間は再び対象になる。履歴は全て残る。
        vc.apply("consent_grant", "u1", T0 + 60)
        _seg, result = vc.speak("u1", T0 + 70)
        self.assertEqual(result.status, "accepted")
        result.request.discard()
        history = vc.consent.history("u1", VOICE_CONSENT_SCOPE)
        self.assertEqual([h["action"] for h in history],
                         ["grant", "revoke", "grant"])

    def test_consent_scope_is_isolated(self):
        vc = SyntheticVc()
        vc.ready("u1", T0)
        vc.apply("consent_revoke", "u1", T0 + 10)
        # 別scopeの同意ではVC文字起こしの同意にならない。
        vc.apply("consent_grant", "u1", T0 + 20, scope="text_reply")
        _seg, result = vc.speak("u1", T0 + 30)
        self.assertEqual(result.reason, "consent_record_missing")

    def test_role_grant_and_revoke_are_both_required(self):
        vc = SyntheticVc()
        # 同意記録だけでは対象外（ロール未付与）。
        vc.apply("consent_grant", "u1", T0)
        vc.apply("adult_confirm", "u1", T0)
        _seg, result = vc.speak("u1", T0 + 10)
        self.assertEqual(result.reason, "consent_role_missing")
        # ロール付与で対象になる。
        vc.apply("role_grant", "u1", T0 + 20)
        _seg, result = vc.speak("u1", T0 + 30)
        self.assertEqual(result.status, "accepted")
        result.request.discard()
        # ロール剥奪で対象外に戻る。同意記録が残っていても同じ。
        vc.apply("role_revoke", "u1", T0 + 40)
        _seg, result = vc.speak("u1", T0 + 50)
        self.assertEqual(result.reason, "consent_role_missing")
        # 再付与で対象に戻る。
        vc.apply("role_grant", "u1", T0 + 60)
        _seg, result = vc.speak("u1", T0 + 70)
        self.assertEqual(result.status, "accepted")
        result.request.discard()


class TestConsentTimingBoundaries(unittest.TestCase):
    def test_grant_exactly_at_segment_start_is_accepted(self):
        vc = SyntheticVc()
        vc.ready("u1", T0 + 100)
        _seg, result = vc.speak("u1", T0 + 100)
        self.assertEqual(result.status, "accepted")
        result.request.discard()

    def test_grant_after_segment_start_does_not_apply_retroactively(self):
        vc = SyntheticVc()
        vc.apply("role_grant", "u1", T0)
        vc.apply("adult_confirm", "u1", T0)
        # 区間開始後に同意しても、開始前の音声は対象にしない。
        vc.apply("consent_grant", "u1", T0 + 102)
        seg, result = vc.speak("u1", T0 + 100, duration=5.0,
                               process_at=T0 + 110)
        self.assertEqual(result.reason,
                         "consent_not_active_for_segment")
        self.assertEqual(bytes(seg.audio), b"\x00" * len(AUDIO))

    def test_revoke_at_segment_start_is_rejected(self):
        vc = SyntheticVc()
        vc.ready("u1", T0)
        vc.apply("consent_revoke", "u1", T0 + 100)
        _seg, result = vc.speak("u1", T0 + 100)
        self.assertEqual(result.reason, "consent_record_missing")

    def test_revoke_during_segment_is_rejected_even_if_regranted(self):
        vc = SyntheticVc()
        vc.ready("u1", T0)
        # 区間中に撤回し、処理前に再同意しても、撤回中の音声を含む
        # 区間は対象にしない。
        vc.apply("consent_revoke", "u1", T0 + 102)
        vc.apply("consent_grant", "u1", T0 + 104)
        seg, result = vc.speak("u1", T0 + 100, duration=5.0,
                               process_at=T0 + 110)
        self.assertEqual(result.reason,
                         "consent_not_active_for_segment")
        self.assertEqual(bytes(seg.audio), b"\x00" * len(AUDIO))
        # 再同意後の新しい区間は対象になる。
        _seg, result = vc.speak("u1", T0 + 120)
        self.assertEqual(result.status, "accepted")
        result.request.discard()

    def test_revoke_after_segment_end_before_processing_is_rejected(self):
        vc = SyntheticVc()
        vc.ready("u1", T0)
        vc.apply("consent_revoke", "u1", T0 + 106)
        _seg, result = vc.speak("u1", T0 + 100, duration=5.0,
                                process_at=T0 + 110)
        self.assertEqual(result.reason,
                         "consent_revoked_during_processing")


class TestSpeakersMinorAndChannel(unittest.TestCase):
    def test_overlapping_speakers_always_quarantine_whole_segment(self):
        vc = SyntheticVc()
        vc.ready("u1", T0)
        vc.ready("u2", T0)  # 同意済みの相手でも分離できない
        for overlapping in (("u2",), ("u3-unknown",), ("u1",),
                            ("u2", "u3-unknown")):
            with self.subTest(overlapping=overlapping):
                seg, result = vc.speak("u1", T0 + 100,
                                       overlapping=overlapping)
                self.assertEqual(result.status, "quarantined_deleted")
                self.assertEqual(result.reason, "overlapping_speakers")
                self.assertEqual(bytes(seg.audio), b"\x00" * len(AUDIO))
        # 単独発話に戻れば対象になる。
        _seg, result = vc.speak("u1", T0 + 200)
        self.assertEqual(result.status, "accepted")
        result.request.discard()

    def test_minor_is_excluded_until_adult_confirmed(self):
        vc = SyntheticVc()
        vc.apply("consent_grant", "u1", T0)
        vc.apply("role_grant", "u1", T0)
        # 18歳以上確認がなければ、同意とロールがあっても対象外。
        seg, result = vc.speak("u1", T0 + 100)
        self.assertEqual(result.reason, "adult_not_confirmed")
        self.assertEqual(bytes(seg.audio), b"\x00" * len(AUDIO))
        vc.apply("adult_confirm", "u1", T0 + 110)
        _seg, result = vc.speak("u1", T0 + 120)
        self.assertEqual(result.status, "accepted")
        result.request.discard()
        # 確認が外れたら再び対象外。
        vc.apply("adult_unconfirm", "u1", T0 + 130)
        _seg, result = vc.speak("u1", T0 + 140)
        self.assertEqual(result.reason, "adult_not_confirmed")

    def test_non_allowed_channel_is_excluded(self):
        vc = SyntheticVc()
        vc.ready("u1", T0)
        seg, result = vc.speak("u1", T0 + 100, channel_id="vc-other")
        self.assertEqual(result.reason, "channel_not_allowed")
        self.assertEqual(bytes(seg.audio), b"\x00" * len(AUDIO))
        _seg, result = vc.speak("u1", T0 + 200, channel_id="vc1")
        self.assertEqual(result.status, "accepted")
        result.request.discard()


class TestSegmentBoundaries(unittest.TestCase):
    def setUp(self):
        self.vc = SyntheticVc()
        self.vc.ready("u1", T0)

    def test_duration_boundaries(self):
        cases = [
            (0.0, "empty_segment"),
            (-1.0, "empty_segment"),
            (math.nan, "invalid_segment"),
            (math.inf, "invalid_segment"),
            (120.001, "segment_too_long"),
        ]
        for duration, reason in cases:
            with self.subTest(duration=duration):
                seg, result = self.vc.speak("u1", T0 + 100,
                                            duration=duration)
                self.assertEqual(result.status, "quarantined_deleted")
                self.assertEqual(result.reason, reason)
                self.assertEqual(bytes(seg.audio), b"\x00" * len(AUDIO))

    def test_max_duration_and_tiny_segment_are_accepted(self):
        for duration in (120.0, 0.001):
            with self.subTest(duration=duration):
                _seg, result = self.vc.speak("u1", T0 + 100,
                                             duration=duration)
                self.assertEqual(result.status, "accepted")
                result.request.discard()

    def test_empty_audio_and_invalid_start_are_quarantined(self):
        _seg, result = self.vc.speak("u1", T0 + 100, audio=b"")
        self.assertEqual(result.reason, "empty_segment")
        seg, result = self.vc.speak("u1", math.nan)
        self.assertEqual(result.reason, "invalid_segment")
        self.assertEqual(bytes(seg.audio), b"\x00" * len(AUDIO))

    def test_quarantine_log_holds_metadata_only(self):
        self.vc.speak("u1", T0 + 100, channel_id="vc-other")
        self.vc.speak("u2", T0 + 100)  # 同意・ロール・成人確認なし
        log = self.vc.pipeline.quarantine_log()
        self.assertEqual(len(log), 2)
        self.assertNotIn("SYNTHETIC", repr(log))
        stats = self.vc.pipeline.stats()
        self.assertEqual(stats["quarantined"], 2)
        self.assertEqual(stats["accepted"], 0)


if __name__ == "__main__":
    unittest.main()
