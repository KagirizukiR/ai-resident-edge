"""VC拝聴→文字起こし→ノート接続の合成1周（第275波）。

実Discord接続・実音声・実モデル・外部送信は使わない。合成PCM
（48kHz stereo）＋偽VAD/ASR境界＋署名付き偽Core＋モックegressで、
同意ロール＋成人ロール＋同意記録が揃った話者だけが文字起こしされ、
その本文が voice_transcript 記憶を経てノート／要約生成の文脈へ
入り、台帳（ログ＋periodic_generation）へ残ることを固定する。
非同意・成人欠落・撤回・文字起こし中の成人ロール剥奪は破棄され、
ASR呼出・記憶・送信のいずれにも残らない。
"""
import hashlib
import json
import sqlite3
import tempfile
import unittest
from dataclasses import replace

from edge.transcribe_local import LocalTranscriber
from shared.signing import derive_public_key, encode_key, sign_payload
from shared.wire import Action, WireInstruction
from tools.run_service import build_edge_service

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
ENV = {"AI_RESIDENT_TENANT_TOKEN": "test-tenant-token-value",
       "AI_RESIDENT_VERIFY_PUBLIC_KEY": encode_key(PUBLIC_KEY)}
CONSENT_ROLE = "role-consent"
ADULT_ROLE = "role-adult"
BASE = 1_700_000_000.0
PCM = b"\x01\x00\x01\x00" * 4800  # 0.1秒の48kHz stereo PCM16（合成）
TRANSCRIPT = "合成の打ち合わせメモです"


def make_config(workdir):
    return {"tenant_id": "tenant-voice-note", "edge": {
        "db_path": f"{workdir}/edge.db",
        "consent_role_id": CONSENT_ROLE,
        "tenant_token": "env:AI_RESIDENT_TENANT_TOKEN",
        "verify_public_key": "env:AI_RESIDENT_VERIFY_PUBLIC_KEY",
        "channels": [{"channel_id": "c1", "kind": "text", "purpose": "general"},
                     {"channel_id": "v1", "kind": "voice", "purpose": "voice_chat"}],
        "core_connection": {"host": "127.0.0.1", "port": 9},
        "discord": {"guild_id": "g1", "adult_role_id": ADULT_ROLE,
                    "discord_token": "env:AI_RESIDENT_DISCORD_TOKEN"},
        "egress": {"mode": "mock"},
        "guard": {"max_posts_per_hour": 10, "max_consecutive": 10},
        "notes": {"interval_seconds": 3600,
                  "retry_cooldown_seconds": 60},
        "worker": {"pending_interval_seconds": 0.5,
                   "heartbeat_interval_seconds": 0.5,
                   "tick_seconds": 0.1},
        "status": {"enabled": False},
    }}


class FakeVad:
    def speech_timestamps(self, samples, sample_rate):
        assert sample_rate == 16000
        return [(0.0, len(samples) / sample_rate)]


class FakeAsr:
    """合成ASR境界。on_callで文字起こし中の状態変化を再現できる。"""

    def __init__(self):
        self.calls = 0
        self.on_call = None

    def transcribe(self, samples, sample_rate, language):
        self.calls += 1
        if self.on_call is not None:
            self.on_call()
        return TRANSCRIPT


class FakeCore:
    """署名付き指示を返すCore役。文脈を記録し、計測予約も通す。"""

    def __init__(self):
        self.calls = []

    def handle_decide(self, *, request_id, destination, now=None,
                      delivery_action="post", kind=None, **kwargs):
        self.calls.append({"request_id": request_id, "kind": kind,
                           "context": kwargs.get("context", "")})
        unsigned = WireInstruction(
            tenant_id="tenant-voice-note", request_id=request_id,
            action=Action.SPEAK, destination=destination,
            text="ノート本文です",
            expires_at=(BASE if now is None else now) + 600,
            signature="", model="mock", estimated_yen=0.0,
            instruction_id=request_id, idempotency_key=request_id,
            delivery_action=delivery_action)
        return replace(unsigned, signature=sign_payload(
            unsigned.payload(), PRIVATE_KEY))

    def reserve_transcription(self, **kwargs):
        return {"accepted": True, "status": "reserved",
                "reserved_transcribe_minutes":
                    kwargs["estimated_minutes"],
                "remaining_transcribe_minutes": 60.0}

    def settle_transcription(self, **kwargs):
        return {"accepted": True, "status": "settled",
                "transcribe_minutes": kwargs["minutes"],
                "reserved_transcribe_minutes": 0.0,
                "remaining_transcribe_minutes": 60.0}

    def release_transcription(self, **kwargs):
        return {"accepted": True, "status": "released",
                "reserved_transcribe_minutes": 0.0,
                "remaining_transcribe_minutes": 60.0}

    def health(self):
        return {"ok": True}

    def send_heartbeat(self, payload):
        return {"ok": True}

    def handle_ack(self, **kwargs):
        return {"ok": True}


class VoiceNoteRoundBase(unittest.TestCase):
    def build(self, tmp, members):
        logs = []
        asr = FakeAsr()
        core = FakeCore()
        service = build_edge_service(
            make_config(tmp), environ=ENV, log=logs.append,
            transcriber=LocalTranscriber(FakeVad(), asr),
            member_info=lambda uid: members.get(
                uid, (frozenset(), False)),
            core_client=core)
        self.addCleanup(service.stop)
        return service, asr, core, logs


class TestVoiceToNoteRound(VoiceNoteRoundBase):
    def test_consented_pcm_reaches_note_and_ledger(self):
        with tempfile.TemporaryDirectory() as tmp:
            members = {"user-1": (frozenset({CONSENT_ROLE, ADULT_ROLE}),
                                  True)}
            service, asr, core, logs = self.build(tmp, members)
            service.grant_voice_consent("user-1", now=BASE - 10)
            service.submit_voice_pcm("user-1", PCM, now=BASE)
            self.assertEqual(service.flush_voice(BASE + 5), 1)
            self.assertEqual(asr.calls, 1)
            counts = service.voice_status()["counts"]
            self.assertEqual(
                (counts["transcribed"], counts["submitted"],
                 counts["metering_settled"]), (1, 1, 1))
            # 文字起こし本文は voice_transcript 記憶として残る。
            self.assertEqual(service.memory.count_user_kind(
                "user-1", "voice_transcript"), 1)
            # 本文は台帳ログへ出さず、文字数だけ残す。
            transcribed = [e for e in logs
                           if e["event"] == "edge.voice.transcribed"]
            self.assertEqual(transcribed[0]["text_chars"],
                             len(TRANSCRIPT))
            self.assertNotIn(TRANSCRIPT, json.dumps(logs))

            # ノート／要約生成の文脈へ文字起こしが接続し、配送される。
            result = service._notes_tick(BASE + 60)
            self.assertEqual(
                [(r["kind"], r["status"]) for r in result["results"]],
                [("long_note", "delivered"), ("summary", "delivered")])
            note_calls = [c for c in core.calls
                          if "long_note" in c["request_id"]]
            self.assertEqual(len(note_calls), 1)
            self.assertIn(TRANSCRIPT, note_calls[0]["context"])
            self.assertEqual(service.status()["mock_sent"], 2)
            # 台帳: notes tickログ＋periodic_generation配送記録。
            ticks = [e for e in logs if e["event"] == "edge.notes.tick"]
            self.assertEqual(len(ticks), 1)
            conn = sqlite3.connect(f"file:{tmp}/edge.db?mode=ro",
                                   uri=True)
            try:
                rows = conn.execute(
                    "SELECT kind, status FROM periodic_generation"
                    " ORDER BY kind").fetchall()
            finally:
                conn.close()
            self.assertEqual(rows, [("long_note", "delivered"),
                                    ("summary", "delivered")])

    def test_nonconsent_and_adult_missing_never_reach_asr(self):
        with tempfile.TemporaryDirectory() as tmp:
            members = {
                # 同意ロール＋成人ロールあり、同意記録なし。
                "no-record": (frozenset({CONSENT_ROLE, ADULT_ROLE}),
                              True),
                # 同意記録＋成人ロールあり、同意ロールなし。
                "no-role": (frozenset({ADULT_ROLE}), True),
                # 同意記録＋同意ロールあり、成人ロールなし。
                "no-adult": (frozenset({CONSENT_ROLE}), False),
            }
            service, asr, core, logs = self.build(tmp, members)
            service.grant_voice_consent("no-role", now=BASE - 10)
            service.grant_voice_consent("no-adult", now=BASE - 10)
            for user in members:
                service.submit_voice_pcm(user, PCM, now=BASE)
            self.assertEqual(service.flush_voice(BASE + 5), 0)
            self.assertEqual(asr.calls, 0)
            buffer_stats = service.voice_buffer.stats()
            self.assertEqual(buffer_stats["buffered_speakers"], 0)
            self.assertEqual(buffer_stats["dropped_packets"], 3)
            for user in members:
                self.assertEqual(service.memory.count_user_kind(
                    user, "voice_transcript"), 0)
            self.assertEqual(service.status()["mock_sent"], 0)
            self.assertNotIn(TRANSCRIPT, json.dumps(logs))

    def test_revoke_before_flush_and_during_transcription(self):
        with tempfile.TemporaryDirectory() as tmp:
            members = {"user-1": (frozenset({CONSENT_ROLE, ADULT_ROLE}),
                                  True)}
            service, asr, core, logs = self.build(tmp, members)
            service.grant_voice_consent("user-1", now=BASE - 10)
            # 区間確定前の撤回: 溜まった音声も消え、ASRへ行かない。
            service.submit_voice_pcm("user-1", PCM, now=BASE)
            self.assertEqual(
                service.voice_buffer.stats()["buffered_speakers"], 1)
            service.revoke_voice_consent("user-1", now=BASE + 1)
            self.assertEqual(
                service.voice_buffer.stats()["buffered_speakers"], 0)
            self.assertEqual(service.flush_voice(BASE + 5), 0)
            self.assertEqual(asr.calls, 0)

            # 文字起こし中の撤回: 結果は記憶・投入・精算へ進まない。
            service.grant_voice_consent("user-1", now=BASE + 10)
            asr.on_call = lambda: service.revoke_voice_consent(
                "user-1", now=BASE + 21)
            service.submit_voice_pcm("user-1", PCM, now=BASE + 20)
            self.assertEqual(service.flush_voice(BASE + 25), 1)
            self.assertEqual(asr.calls, 1)
            counts = service.voice_status()["counts"]
            self.assertEqual(
                (counts["transcribed"], counts["submitted"],
                 counts["metering_settled"]), (0, 0, 0))
            self.assertEqual(service.memory.count_user_kind(
                "user-1", "voice_transcript"), 0)
            quarantined = [e for e in logs
                           if e["event"] == "edge.voice.quarantined"]
            self.assertEqual(quarantined[-1]["reason"],
                             "consent_revoked_during_transcription")
            self.assertNotIn(TRANSCRIPT, json.dumps(logs))

    def test_adult_role_removed_during_transcription_discards(self):
        with tempfile.TemporaryDirectory() as tmp:
            members = {"user-1": (frozenset({CONSENT_ROLE, ADULT_ROLE}),
                                  True)}
            service, asr, core, logs = self.build(tmp, members)
            service.grant_voice_consent("user-1", now=BASE - 10)
            # 文字起こし中に成人ロールだけ外れる。
            asr.on_call = lambda: members.update(
                {"user-1": (frozenset({CONSENT_ROLE}), False)})
            service.submit_voice_pcm("user-1", PCM, now=BASE)
            self.assertEqual(service.flush_voice(BASE + 5), 1)
            self.assertEqual(asr.calls, 1)
            counts = service.voice_status()["counts"]
            self.assertEqual(
                (counts["transcribed"], counts["submitted"],
                 counts["metering_settled"]), (0, 0, 0))
            self.assertEqual(counts["metering_released"], 1)
            self.assertEqual(service.memory.count_user_kind(
                "user-1", "voice_transcript"), 0)
            quarantined = [e for e in logs
                           if e["event"] == "edge.voice.quarantined"]
            self.assertEqual(
                quarantined[-1]["reason"],
                "adult_role_removed_during_transcription")
            self.assertNotIn(TRANSCRIPT, json.dumps(logs))
            self.assertEqual(service.status()["mock_sent"], 0)


if __name__ == "__main__":
    unittest.main()
