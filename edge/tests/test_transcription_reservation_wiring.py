"""文字起こし上限の事前予約の入口配線テスト（レーンC第234波）。

合成PCM＋偽VAD/ASR＋Coreクライアントのスタブで、開始前予約→
文字起こし→実分数精算、上限超過の開始前拒否、Core到達不可時の
fail-closed、失敗・同意撤回時の予約解放、精算失敗時の破棄を固定
する。実Core往復は core 側
integration/tests/test_transcription_reservation_wiring.py が持つ。
"""
import hashlib
import json
import tempfile
import unittest

from edge.transcribe_local import LocalTranscriber
from shared.signing import derive_public_key, encode_key
from shared.wire import QuotaExceededError
from tools.run_service import build_edge_service

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
ENV = {"AI_RESIDENT_TENANT_TOKEN": "test-tenant-token-value",
       "AI_RESIDENT_VERIFY_PUBLIC_KEY": encode_key(PUBLIC_KEY)}
CONSENT_ROLE = "role-consent"
ADULT_ROLE = "role-adult"
GUIDE = "c-consent"
BASE = 1_700_000_000.0
PCM = b"\x01\x00\x01\x00" * 4800  # 0.1秒の48kHz stereo PCM16


def make_config(workdir):
    return {"tenant_id": "tenant-reservation-test", "edge": {
        "db_path": f"{workdir}/edge.db",
        "consent_role_id": CONSENT_ROLE,
        "tenant_token": "env:AI_RESIDENT_TENANT_TOKEN",
        "verify_public_key": "env:AI_RESIDENT_VERIFY_PUBLIC_KEY",
        "channels": [{"channel_id": "c1", "kind": "text", "purpose": "general"},
                     {"channel_id": "v1", "kind": "voice", "purpose": "voice_chat"}],
        "core_connection": {"host": "127.0.0.1", "port": 9},
        "discord": {"guild_id": "g1", "adult_role_id": ADULT_ROLE,
                    "discord_token": "env:AI_RESIDENT_DISCORD_TOKEN"},
        "consent_guide": {"channel_id": GUIDE},
        "status": {"enabled": True, "host": "127.0.0.1", "port": 0},
        "worker": {"pending_interval_seconds": 0.5,
                   "heartbeat_interval_seconds": 0.5,
                   "tick_seconds": 0.1},
    }}


class FakeVad:
    """音声の前半だけを発話区間として返す（実分数＜推定分数）。"""

    def speech_timestamps(self, samples, sample_rate):
        return [(0.0, len(samples) / sample_rate / 2.0)]


class FakeAsr:
    def __init__(self, *, fail=False, on_call=None):
        self.calls = 0
        self.fail = fail
        self.on_call = on_call
        self.metering_snapshot = None

    def transcribe(self, samples, sample_rate, language):
        self.calls += 1
        if self.on_call is not None:
            self.on_call()
        if self.fail:
            raise RuntimeError("synthetic asr failure")
        return "synthetic transcript"


class FakeMetering:
    """Core予約APIのスタブ。呼び出し順と引数を記録する。"""

    def __init__(self, *, reserve_error=None, reserve_result=None,
                 settle_error=None):
        self.calls = []
        self.reserve_error = reserve_error
        self.reserve_result = reserve_result
        self.settle_error = settle_error

    def install(self, service):
        service.core_client.reserve_transcription = self.reserve
        service.core_client.settle_transcription = self.settle
        service.core_client.release_transcription = self.release
        return self

    def reserve(self, *, request_id, estimated_minutes):
        self.calls.append(("reserve", request_id, estimated_minutes))
        if self.reserve_error is not None:
            raise self.reserve_error
        if self.reserve_result is not None:
            return dict(self.reserve_result)
        return {"accepted": True, "status": "reserved",
                "reserved_transcribe_minutes": estimated_minutes,
                "remaining_transcribe_minutes": 60.0}

    def settle(self, *, request_id, minutes):
        self.calls.append(("settle", request_id, minutes))
        if self.settle_error is not None:
            raise self.settle_error
        return {"accepted": True, "status": "settled",
                "transcribe_minutes": minutes,
                "reserved_transcribe_minutes": 0.0,
                "remaining_transcribe_minutes": 60.0}

    def release(self, *, request_id, reason=""):
        self.calls.append(("release", request_id, reason))
        return {"accepted": True, "status": "released",
                "reserved_transcribe_minutes": 0.0,
                "remaining_transcribe_minutes": 60.0}

    def kinds(self):
        return [kind for kind, _rid, _value in self.calls]


class TestTranscriptionReservationEntry(unittest.TestCase):
    def _build(self, tmp, logs, asr):
        members = {"user-1": (frozenset({CONSENT_ROLE, ADULT_ROLE}),
                              True)}
        service = build_edge_service(
            make_config(tmp), environ=ENV, log=logs.append,
            transcriber=LocalTranscriber(
                FakeVad(), asr, pad_seconds=0.0),
            member_info=lambda user_id: members.get(
                user_id, (frozenset(), False)))
        service.grant_voice_consent("user-1", now=BASE - 10)
        return service

    def _speak(self, service):
        service.submit_voice_pcm("user-1", PCM, now=BASE)
        return service.flush_voice(BASE + 5)

    def _quarantine_reasons(self, logs):
        return [e["reason"] for e in logs
                if e["event"] == "edge.voice.quarantined"]

    def test_reserve_before_transcribe_then_settle_actual(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            metering = FakeMetering()
            asr = FakeAsr(on_call=lambda: setattr(
                asr, "metering_snapshot", metering.kinds()))
            service = self._build(tmp, logs, asr)
            metering.install(service)
            try:
                self.assertEqual(self._speak(service), 1)
                # 予約は文字起こし開始前に確定している。
                self.assertEqual(asr.metering_snapshot, ["reserve"])
                self.assertEqual(metering.kinds(),
                                 ["reserve", "settle"])
                estimated = metering.calls[0][2]
                actual = metering.calls[1][2]
                self.assertGreaterEqual(estimated, 0.1 / 60.0)
                self.assertGreater(actual, 0)
                self.assertLess(actual, estimated)  # 差分返却側
                self.assertEqual(metering.calls[0][1],
                                 metering.calls[1][1])
                counts = service.voice_status()["counts"]
                self.assertEqual(counts["transcribed"], 1)
                self.assertEqual(counts["submitted"], 1)
                self.assertEqual(counts["metering_reserved"], 1)
                self.assertEqual(counts["metering_settled"], 1)
                self.assertEqual(counts["metering_released"], 0)
                # 状態表示へ used/reserved/remaining と件数が反映される。
                service.core_client.health = lambda: True
                service.core_client.fetch_customer_usage = lambda: {
                    "generations": 0, "reserved_generations": 0,
                    "transcribe_minutes": actual,
                    "reserved_transcribe_minutes": 0.25,
                    "limits": {"generations_per_month": 100,
                               "transcribe_minutes_per_month": 60.0}}
                service._usage_cache = None
                payload = service.customer_status()
                resource = payload["usage"]["transcribe_minutes"]
                self.assertAlmostEqual(resource["used"], actual,
                                       places=4)
                self.assertEqual(resource["reserved"], 0.25)
                self.assertAlmostEqual(
                    resource["remaining"], 60.0 - actual - 0.25,
                    places=4)
                self.assertEqual(
                    payload["operating"]["voice_metering_reserved"], 1)
                self.assertEqual(
                    payload["operating"]["voice_metering_settled"], 1)
                self.assertNotIn("synthetic transcript",
                                 json.dumps(logs))
            finally:
                service.stop()

    def test_over_limit_rejected_before_transcribe(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            asr = FakeAsr()
            service = self._build(tmp, logs, asr)
            metering = FakeMetering(
                reserve_error=QuotaExceededError(
                    "transcribe-minute cap exceeded")).install(service)
            try:
                self.assertEqual(self._speak(service), 1)
                self.assertEqual(asr.calls, 0)  # 開始前に拒否
                self.assertEqual(metering.kinds(), ["reserve"])
                self.assertEqual(
                    self._quarantine_reasons(logs),
                    ["transcription_quota_exceeded"])
                counts = service.voice_status()["counts"]
                self.assertEqual(counts["transcribed"], 0)
                self.assertEqual(counts["submitted"], 0)
                self.assertEqual(counts["metering_rejected"], 1)
            finally:
                service.stop()

    def test_core_unreachable_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            asr = FakeAsr()
            service = self._build(tmp, logs, asr)
            metering = FakeMetering(
                reserve_error=ConnectionError(
                    "gateway unreachable")).install(service)
            try:
                self.assertEqual(self._speak(service), 1)
                self.assertEqual(asr.calls, 0)
                self.assertEqual(metering.kinds(), ["reserve"])
                self.assertEqual(
                    self._quarantine_reasons(logs),
                    ["transcription_reservation_unavailable"])
                counts = service.voice_status()["counts"]
                self.assertEqual(counts["metering_failed"], 1)
                self.assertEqual(counts["submitted"], 0)
            finally:
                service.stop()

    def test_transcription_failure_releases_reservation(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            asr = FakeAsr(fail=True)
            service = self._build(tmp, logs, asr)
            metering = FakeMetering().install(service)
            try:
                self.assertEqual(self._speak(service), 1)
                self.assertEqual(asr.calls, 1)
                self.assertEqual(metering.kinds(),
                                 ["reserve", "release"])
                self.assertEqual(metering.calls[1][2],
                                 "transcription_failed")
                self.assertEqual(self._quarantine_reasons(logs),
                                 ["transcription_failed"])
                counts = service.voice_status()["counts"]
                self.assertEqual(counts["transcribed"], 0)
                self.assertEqual(counts["submitted"], 0)
                self.assertEqual(counts["metering_released"], 1)
            finally:
                service.stop()

    def test_revoke_during_transcription_releases_and_discards(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            service_holder = {}

            def revoke_midway():
                # 同意案内チャンネルの撤回ボタン操作を模す。
                service_holder["service"].handle_consent_event({
                    "event_id": "evt-revoke-mid", "channel_id": GUIDE,
                    "author_id": "user-1", "kind": "button",
                    "custom_id": "consent:revoke",
                    "created_at": BASE + 2}, now=BASE + 2)

            asr = FakeAsr(on_call=revoke_midway)
            service = self._build(tmp, logs, asr)
            service_holder["service"] = service
            metering = FakeMetering().install(service)
            try:
                self.assertEqual(self._speak(service), 1)
                self.assertEqual(asr.calls, 1)
                # 撤回時に進行中予約が解放され、精算は行われない。
                self.assertEqual(metering.kinds()[0], "reserve")
                self.assertIn("release", metering.kinds())
                self.assertNotIn("settle", metering.kinds())
                reasons = [value for kind, _rid, value in metering.calls
                           if kind == "release"]
                self.assertTrue(
                    all(r == "consent_revoked" for r in reasons))
                self.assertEqual(
                    self._quarantine_reasons(logs),
                    ["consent_revoked_during_transcription"])
                counts = service.voice_status()["counts"]
                self.assertEqual(counts["transcribed"], 0)
                self.assertEqual(counts["submitted"], 0)
                self.assertFalse(service.is_voice_consented("user-1"))
                self.assertNotIn("synthetic transcript",
                                 json.dumps(logs))
            finally:
                service.stop()

    def test_duplicate_settled_reservation_skips_transcribe(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            asr = FakeAsr()
            service = self._build(tmp, logs, asr)
            metering = FakeMetering(reserve_result={
                "accepted": False, "status": "settled",
                "duplicate": True}).install(service)
            try:
                self.assertEqual(self._speak(service), 1)
                self.assertEqual(asr.calls, 0)
                self.assertEqual(metering.kinds(), ["reserve"])
                self.assertEqual(self._quarantine_reasons(logs),
                                 ["transcription_already_settled"])
                counts = service.voice_status()["counts"]
                self.assertEqual(counts["submitted"], 0)
            finally:
                service.stop()

    def test_settle_failure_releases_and_discards(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            asr = FakeAsr()
            service = self._build(tmp, logs, asr)
            metering = FakeMetering(
                settle_error=QuotaExceededError(
                    "transcribe-minute cap exceeded")).install(service)
            try:
                self.assertEqual(self._speak(service), 1)
                self.assertEqual(asr.calls, 1)
                self.assertEqual(metering.kinds(),
                                 ["reserve", "settle", "release"])
                self.assertEqual(metering.calls[2][2], "settle_failed")
                self.assertEqual(self._quarantine_reasons(logs),
                                 ["transcription_settle_failed"])
                counts = service.voice_status()["counts"]
                self.assertEqual(counts["transcribed"], 0)
                self.assertEqual(counts["submitted"], 0)
                self.assertEqual(counts["metering_failed"], 1)
            finally:
                service.stop()


if __name__ == "__main__":
    unittest.main()
