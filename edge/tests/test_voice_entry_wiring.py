"""Edge入口のVC経路配線テスト。実Discord接続・実モデルは使わない。

合成PCM（48kHz stereo）＋偽VAD/ASRの LocalTranscriber で、
同意なし／同意ロールなし／同意あり／撤回即時反映の分岐と、
トークン未設定時の無効化＋明示ログを入口経由で固定する。
"""
import hashlib
import json
import sqlite3
import tempfile
import unittest

from edge.transcribe_local import LocalTranscriber
from shared.signing import derive_public_key, encode_key
from tools.run_service import build_edge_service, check_service

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
ENV = {"AI_RESIDENT_TENANT_TOKEN": "test-tenant-token-value",
       "AI_RESIDENT_VERIFY_PUBLIC_KEY": encode_key(PUBLIC_KEY)}
CONSENT_ROLE = "role-consent"
ADULT_ROLE = "role-adult"
BASE = 1_700_000_000.0
PCM = b"\x01\x00\x01\x00" * 4800  # 0.1秒の48kHz stereo PCM16


def make_config(workdir, **edge_over):
    edge = {
        "db_path": f"{workdir}/edge.db",
        "consent_role_id": CONSENT_ROLE,
        "tenant_token": "env:AI_RESIDENT_TENANT_TOKEN",
        "verify_public_key": "env:AI_RESIDENT_VERIFY_PUBLIC_KEY",
        "channels": [{"channel_id": "c1", "kind": "text", "purpose": "general"},
                     {"channel_id": "v1", "kind": "voice", "purpose": "voice_chat"}],
        "core_connection": {"host": "127.0.0.1", "port": 9},
        "discord": {"guild_id": "g1", "adult_role_id": ADULT_ROLE,
                    "discord_token": "env:AI_RESIDENT_DISCORD_TOKEN"},
        "worker": {"pending_interval_seconds": 0.5,
                   "heartbeat_interval_seconds": 0.5,
                   "tick_seconds": 0.1},
    }
    edge.update(edge_over)
    return {"tenant_id": "tenant-voice-test", "edge": edge}


class FakeVad:
    def speech_timestamps(self, samples, sample_rate):
        assert sample_rate == 16000
        return [(0.0, len(samples) / sample_rate)]


class FakeAsr:
    def __init__(self):
        self.calls = 0

    def transcribe(self, samples, sample_rate, language):
        self.calls += 1
        return "synthetic transcript"


def member_info_factory(members):
    def member_info(user_id):
        return members.get(user_id, (frozenset(), False))
    return member_info


class TestVoiceCheckSettings(unittest.TestCase):
    def test_token_unset_disables_voice_with_reason(self):
        with tempfile.TemporaryDirectory() as tmp:
            status = check_service("edge", make_config(tmp), environ=ENV)
            self.assertTrue(status["ok"], status)
            self.assertFalse(status["voice_enabled"])
            self.assertEqual(status["voice_disabled_reason"],
                             "discord_token_unset")
            self.assertEqual(status["voice_channel_id"], "v1")
            self.assertEqual(status["voice_consent_role_id"], CONSENT_ROLE)
            self.assertEqual(status["voice_response_channel_id"], "c1")
            self.assertNotIn("test-tenant-token-value", json.dumps(status))

    def test_token_present_without_models_disables_voice(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = {**ENV, "AI_RESIDENT_DISCORD_TOKEN": "dummy-token"}
            status = check_service("edge", make_config(tmp), environ=env)
            self.assertFalse(status["voice_enabled"])
            self.assertEqual(status["voice_disabled_reason"],
                             "transcriber_model_unset")
            self.assertNotIn("dummy-token", json.dumps(status))

    def test_all_present_enables_voice_in_check(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = {**ENV,
                   "AI_RESIDENT_DISCORD_TOKEN": "dummy-token",
                   "AI_RESIDENT_SILERO_VAD_MODEL": "/models/silero.onnx",
                   "AI_RESIDENT_WHISPER_MODEL": "/models/whisper"}
            status = check_service("edge", make_config(tmp), environ=env)
            self.assertTrue(status["voice_enabled"], status)
            self.assertEqual(status["voice_disabled_reason"], "")

    def test_config_disabled_and_bad_response_channel(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_config(tmp, voice={"enabled": False})
            status = check_service("edge", config, environ=ENV)
            self.assertEqual(status["voice_disabled_reason"],
                             "config_disabled")
            bad = make_config(
                tmp, voice={"response_channel_id": "not-a-channel"})
            with self.assertRaises(Exception):
                check_service("edge", bad, environ=ENV)


class TestVoiceEntryBranches(unittest.TestCase):
    def _build(self, tmp, logs, members):
        asr = FakeAsr()
        service = build_edge_service(
            make_config(tmp), environ=ENV, log=logs.append,
            transcriber=LocalTranscriber(FakeVad(), asr),
            member_info=member_info_factory(members))
        # 事前予約のCore経路はスタブで通す（実Core往復は
        # test_transcription_reservation_wiring とcore側で固定）。
        service.core_client.reserve_transcription = lambda **kw: {
            "accepted": True, "status": "reserved",
            "reserved_transcribe_minutes": kw["estimated_minutes"],
            "remaining_transcribe_minutes": 60.0}
        service.core_client.settle_transcription = lambda **kw: {
            "accepted": True, "status": "settled",
            "transcribe_minutes": kw["minutes"],
            "reserved_transcribe_minutes": 0.0,
            "remaining_transcribe_minutes": 60.0}
        service.core_client.release_transcription = lambda **kw: {
            "accepted": True, "status": "released",
            "reserved_transcribe_minutes": 0.0,
            "remaining_transcribe_minutes": 60.0}
        return service, asr

    def test_start_logs_voice_disabled_when_token_unset(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            service, _asr = self._build(tmp, logs, {})
            service.start()
            try:
                disabled = [e for e in logs
                            if e["event"] == "edge.voice.disabled"]
                self.assertEqual(len(disabled), 1)
                self.assertEqual(disabled[0]["reason"],
                                 "discord_token_unset")
                self.assertFalse(service.voice_enabled)
                # 部品自体は組み立てられている（接続だけしない）。
                self.assertIsNotNone(service.voice_buffer)
                self.assertIsNotNone(service.voice_pipeline)
                self.assertIsNotNone(service.transcriber)
                self.assertEqual(service.voice_status()["disabled_reason"],
                                 "discord_token_unset")
            finally:
                service.stop()

    def test_consent_branches_and_revoke_immediate(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            members = {
                "user-1": (frozenset({CONSENT_ROLE, ADULT_ROLE}), True),
                "user-2": (frozenset({ADULT_ROLE}), True),  # 同意ロールなし
            }
            service, asr = self._build(tmp, logs, members)
            try:
                # 同意記録なし: バッファへ入らず文字起こしもされない。
                service.submit_voice_pcm("user-1", PCM, now=BASE)
                self.assertEqual(service.flush_voice(BASE + 5), 0)
                self.assertEqual(asr.calls, 0)
                self.assertFalse(service.is_voice_consented("user-1"))

                # 同意記録ありでも同意ロールが無ければ対象外。
                service.grant_voice_consent("user-2", now=BASE - 10)
                service.submit_voice_pcm("user-2", PCM, now=BASE)
                self.assertEqual(service.flush_voice(BASE + 5), 0)
                self.assertEqual(asr.calls, 0)

                # 同意ロール＋同意記録＋成人確認: 文字起こし→候補投入。
                service.grant_voice_consent("user-1", now=BASE - 10)
                self.assertTrue(service.is_voice_consented("user-1"))
                service.submit_voice_pcm("user-1", PCM, now=BASE)
                self.assertEqual(service.flush_voice(BASE + 5), 1)
                self.assertEqual(asr.calls, 1)
                counts = service.voice_status()["counts"]
                self.assertEqual(counts["transcribed"], 1)
                self.assertEqual(counts["submitted"], 1)
                transcribed = [e for e in logs
                               if e["event"] == "edge.voice.transcribed"]
                self.assertEqual(len(transcribed), 1)
                self.assertEqual(transcribed[0]["text_chars"],
                                 len("synthetic transcript"))
                # 本文はログへ出さない。
                self.assertNotIn("synthetic transcript", json.dumps(logs))

                # 撤回即時反映: 溜まっている分も消え、以後の音声も対象外。
                service.submit_voice_pcm("user-1", PCM, now=BASE + 20)
                self.assertEqual(
                    service.voice_buffer.stats()["buffered_speakers"], 1)
                # 記憶内の音声分は撤回で消え、text分は残る（kind列）。
                service.memory.record(
                    "vc1", "user-1", "past voice text", BASE,
                    kind="voice_transcript")
                service.memory.record(
                    "c1", "user-1", "past text", BASE, kind="text")
                service.revoke_voice_consent("user-1", now=BASE + 21)
                self.assertEqual(
                    service.memory.count_user_kind(
                        "user-1", "voice_transcript"), 0)
                self.assertEqual(
                    service.memory.count_user_kind("user-1", "text"), 1)
                self.assertNotIn("past voice text", json.dumps(logs))
                self.assertFalse(service.is_voice_consented("user-1"))
                self.assertEqual(
                    service.voice_buffer.stats()["buffered_speakers"], 0)
                revoke_logs = [e for e in logs
                               if e["event"] == "edge.voice.consent_revoke"]
                self.assertTrue(revoke_logs[-1]["buffer_dropped"])
                self.assertEqual(service.flush_voice(BASE + 30), 0)
                service.submit_voice_pcm("user-1", PCM, now=BASE + 22)
                self.assertEqual(service.flush_voice(BASE + 30), 0)
                self.assertEqual(asr.calls, 1)

                # 同意記録はSQLに残る（grant/revokeの履歴）。
                history = service.consent.history(
                    "user-1", "voice_transcription")
                self.assertEqual([h["action"] for h in history],
                                 ["grant", "revoke"])
                conn = sqlite3.connect(f"{tmp}/edge.db")
                try:
                    rows = conn.execute(
                        "SELECT action FROM consent WHERE user_id = ?"
                        " ORDER BY id", ("user-1",)).fetchall()
                finally:
                    conn.close()
                self.assertEqual([r[0] for r in rows], ["grant", "revoke"])
            finally:
                service.stop()


if __name__ == "__main__":
    unittest.main()
