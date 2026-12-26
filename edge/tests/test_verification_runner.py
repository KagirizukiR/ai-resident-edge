"""検証用runner配線のテスト（合成のみ・実接続なし）。

実証6点（preflight・text応答・権限不足検出・heartbeat/metrics・
kill switch・同意付与/撤回＋VCローカル文字起こし）が、トークン取得後に
即実行できる配線になっていることを、代役Core/transport/adapterで固定する。
"""
import asyncio
import dataclasses
import hashlib
import json
import tempfile
import time
import unittest
from pathlib import Path

from edge.discord_adapter import MockDiscordTransport
from edge.discord_live import BotSessionHealth, GatewayHealth
from edge.transcribe_local import TranscriptResult
from integration.verification_runner import (VerificationConfig,
                                             VerificationRunner)
from shared.signing import derive_public_key, sign_payload
from shared.wire import Action, WireInstruction

PRIVATE_KEY = hashlib.sha256(b"verification-runner-test-seed").digest()
PUBLIC_KEY_HEX = derive_public_key(PRIVATE_KEY).hex()
TEXT_CHANNEL = "111"
VOICE_CHANNEL = "222"
CONSENT_ROLE = "333"
ADULT_ROLE = "444"


class FakeCore:
    """署名付き指示を返すCore代役。ackも受ける。"""

    def __init__(self):
        self.decide_calls = 0
        self.acks = []

    def handle_decide(self, *, tenant_id, token, request_id, kind,
                      context, signals, destination, now=None,
                      reply_to=None, delivery_action="post"):
        self.decide_calls += 1
        instruction = WireInstruction(
            tenant_id=tenant_id, request_id=request_id,
            action=Action.SPEAK, destination=destination,
            text="synthetic reply", expires_at=float(now) + 300.0,
            signature="", model="fake", estimated_yen=0.0,
            instruction_id=f"inst-{request_id}",
            idempotency_key=f"idem-{request_id}",
            delivery_action=delivery_action, reply_to=reply_to)
        return dataclasses.replace(
            instruction,
            signature=sign_payload(instruction.payload(), PRIVATE_KEY))

    def send_ack(self, payload):
        self.acks.append(dict(payload))
        return {"accepted": True}

    def health(self):
        return True


class FakeLiveAdapter:
    """DiscordLiveAdapter代役。preflight結果を差し替えられる。"""

    def __init__(self, transport, clock):
        self._transport = transport
        self._clock = clock
        self.health = GatewayHealth()
        self.client = None
        self.voice_buffer = None
        self.preflight_result = {
            "ok": True,
            "checks": {"bot_token_valid": True, "send_messages": True,
                       "target_channels_registered": True,
                       "vc_connect": True, "consent_role_exists": True,
                       "adult_role_exists": True},
            "missing_by_channel": {}, "voice_missing": []}
        self.on_start = None
        self.voice_connects = 0
        self.closed = False

    def transport(self):
        return self._transport

    def preflight(self):
        return json.loads(json.dumps(self.preflight_result))

    async def start(self, environ=None):
        self.health.record_ready(self._clock())
        if self.on_start is not None:
            self.on_start()
        await asyncio.sleep(3600)

    async def close(self):
        self.closed = True

    async def connect_voice(self):
        self.voice_connects += 1


class FakeTranscriber:
    def transcribe_request(self, request):
        pcm = request.consume_audio()
        return TranscriptResult(
            request_id=request.request_id, speaker_id=request.speaker_id,
            channel_id=request.channel_id, language="ja",
            text="synthetic transcript", segments=(),
            audio_seconds=len(pcm) / 32000.0, speech_seconds=0.1)


def healthy_session(config=None, environ=None):
    return BotSessionHealth(
        {"status": "healthy", "bot_id": "999",
         "bot_username": "synthetic-bot", "portal_login_needed": False}, 0)


class VerificationRunnerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.clock = [1_800_000_000.0]
        self.transport = MockDiscordTransport()
        self.core = FakeCore()
        self.live = FakeLiveAdapter(self.transport,
                                    lambda: self.clock[0])
        self.members = {
            "user-1": (frozenset({CONSENT_ROLE, ADULT_ROLE}), True),
            "user-2": (frozenset({CONSENT_ROLE, ADULT_ROLE}), True),
        }
        config = VerificationConfig(
            tenant_id="tenant-a", db_path=str(root / "edge.db"),
            state_dir=str(root / "verification"), guild_id="555",
            text_channel_ids=(TEXT_CHANNEL,),
            voice_channel_id=VOICE_CHANNEL,
            consent_role_id=CONSENT_ROLE, adult_role_id=ADULT_ROLE,
            verify_public_key=PUBLIC_KEY_HEX, core_port=8443,
            core_use_tls=True, metrics_interval_seconds=60.0,
            preflight_interval_seconds=30.0)
        self.runner = VerificationRunner(
            config, environ={"AI_RESIDENT_TENANT_TOKEN": "synthetic"},
            core=self.core, transport=self.transport,
            live_adapter=self.live, transcriber=FakeTranscriber(),
            session_checker=healthy_session,
            member_info=lambda uid: self.members.get(
                uid, (frozenset(), False)),
            now_fn=lambda: self.clock[0])
        self.state_dir = root / "verification"

    def ledger(self):
        path = self.state_dir / "verification-ledger.jsonl"
        if not path.exists():
            return []
        return [json.loads(line) for line in
                path.read_text(encoding="utf-8").splitlines() if line]

    def jsonl(self, name):
        path = self.state_dir / name
        if not path.exists():
            return []
        return [json.loads(line) for line in
                path.read_text(encoding="utf-8").splitlines() if line]

    def event(self, event_id, at=None):
        return {"event_id": event_id, "channel_id": TEXT_CHANNEL,
                "author_id": "user-1", "text": "synthetic mention",
                "created_at": self.clock[0] if at is None else at,
                "is_bot": False, "mentions_self": True,
                "reply_to_self": False, "reply_to": None}

    def wait_posted(self, count):
        deadline = time.time() + 5.0
        while time.time() < deadline:
            if len(self.transport.requests) >= count:
                return
            time.sleep(0.02)
        self.fail(f"posted {len(self.transport.requests)} < {count}")

    # -- 設定 ------------------------------------------------------------
    def test_config_from_dict_and_missing_fields(self):
        config = VerificationConfig.from_config_dict({
            "tenant_id": "tenant-a",
            "edge": {
                "db_path": "data/edge.db",
                "consent_role_id": CONSENT_ROLE,
                "tenant_token": "env:AI_RESIDENT_TENANT_TOKEN",
                "verify_public_key": "env:AI_RESIDENT_VERIFY_PUBLIC_KEY",
                "channels": [
                    {"channel_id": TEXT_CHANNEL, "kind": "text", "purpose": "general"},
                    {"channel_id": VOICE_CHANNEL, "kind": "voice", "purpose": "voice_chat"}],
                "core_connection": {"host": "core.example.jp",
                                    "port": 8443, "use_tls": True},
                "discord": {"guild_id": "555",
                            "adult_role_id": ADULT_ROLE,
                            "discord_token":
                                "env:AI_RESIDENT_DISCORD_TOKEN"},
                "verification": {"state_dir": "data/verification"},
            }}, environ={"AI_RESIDENT_VERIFY_PUBLIC_KEY": PUBLIC_KEY_HEX})
        self.assertEqual(config.missing_fields(), [])
        self.assertEqual(config.text_channel_ids, (TEXT_CHANNEL,))
        self.assertEqual(config.voice_channel_id, VOICE_CHANNEL)
        self.assertEqual(config.discord_token_env,
                         "AI_RESIDENT_DISCORD_TOKEN")
        self.assertEqual(
            VerificationConfig(tenant_id="t", db_path="x.db",
                               state_dir="s").missing_fields()[:2],
            ["edge.discord.guild_id", "edge.channels[text]"])

    def test_config_adult_role_voice_section_precedence(self):
        base = {"tenant_id": "tenant-a", "edge": {
            "db_path": "data/edge.db", "consent_role_id": CONSENT_ROLE,
            "channels": [{"channel_id": TEXT_CHANNEL, "kind": "text", "purpose": "general"},
                         {"channel_id": VOICE_CHANNEL, "kind": "voice", "purpose": "voice_chat"}],
            "core_connection": {"port": 8443},
            "discord": {"guild_id": "555"},
            "voice": {"adult_role_id": ADULT_ROLE}}}
        config = VerificationConfig.from_config_dict(base, environ={})
        self.assertEqual(config.adult_role_id, ADULT_ROLE)
        self.assertNotIn("edge.discord.adult_role_id",
                         config.missing_fields())
        base["edge"]["discord"]["adult_role_id"] = "999"
        config = VerificationConfig.from_config_dict(base, environ={})
        self.assertEqual(config.adult_role_id, ADULT_ROLE)  # voice優先

    def test_adult_consent_composition_fail_closed(self):
        # 実_member_info（clientのロール読み）＋ConsentStore＋
        # ConsentVoiceBufferの合成。同意記録があっても成人ロール
        # 欠落・同意ロール欠落は破棄、全て揃った話者だけ通る。
        from types import SimpleNamespace
        roles = {"1001": (CONSENT_ROLE, ADULT_ROLE),
                 "1002": (CONSENT_ROLE,),
                 "1003": (ADULT_ROLE,)}
        guild = SimpleNamespace(get_member=lambda uid: SimpleNamespace(
            roles=[SimpleNamespace(id=int(r))
                   for r in roles.get(str(uid), ())]))
        self.live.client = SimpleNamespace(
            get_guild=lambda gid: guild)
        self.runner.member_info = None  # 実_member_infoを使う
        self.runner.assemble("999")
        pcm = b"\x01\x00\x01\x00" * 4800
        for uid in roles:
            self.runner.grant_consent(uid, now=self.clock[0] - 10.0)
            self.runner._voice_buffer.write_pcm(
                uid, pcm, self.clock[0])
        self.assertEqual(
            self.runner.flush_voice(self.clock[0] + 5.0), 1)
        transcripts = self.jsonl("transcripts.jsonl")
        self.assertEqual([t["speaker_id"] for t in transcripts],
                         ["1001"])
        self.assertEqual(
            self.runner._voice_buffer.stats()["dropped_packets"], 2)

    def test_run_returns_2_when_config_missing(self):
        runner = VerificationRunner(VerificationConfig(
            tenant_id="t", db_path=str(Path(self.tmp.name) / "x.db"),
            state_dir=str(Path(self.tmp.name) / "state")))
        self.assertEqual(asyncio.run(runner.run()), 2)
        self.assertEqual(self.ledger(), [])

    def test_run_returns_session_exit_code_without_connecting(self):
        self.runner.session_checker = lambda config=None, environ=None: \
            BotSessionHealth({"status": "api_error", "http": 401,
                              "portal_login_needed": True}, 3)
        self.assertEqual(asyncio.run(self.runner.run()), 3)
        self.assertFalse(self.runner.status()["assembled"])
        self.assertEqual(self.ledger()[-1]["type"], "session_check")
        self.assertEqual(self.ledger()[-1]["status"], "api_error")

    # -- 1+2+4: preflight・text応答・metrics（常駐経路） ------------------
    def test_run_preflight_text_response_and_metrics(self):
        self.runner.config = dataclasses.replace(
            self.runner.config, metrics_interval_seconds=0.2,
            preflight_interval_seconds=0.2)
        # 常駐経路は実時刻で回す（周期タスクとpipelineの時刻を合わせる）。
        self.runner.now_fn = time.time
        self.live._clock = time.time
        self.live.on_start = lambda: self.runner.submit_event(
            self.event("e1", at=time.time()))
        exit_code = asyncio.run(
            self.runner.run(duration_seconds=1.2))
        self.assertEqual(exit_code, 0)
        self.assertTrue(self.live.closed)
        self.assertEqual(self.live.voice_connects, 1)
        self.assertEqual(len(self.transport.requests), 1)
        self.assertEqual(self.transport.requests[0].content,
                         "synthetic reply")
        decisions = [r for r in self.ledger()
                     if r["type"] == "decision"]
        self.assertEqual(len(decisions), 1)
        self.assertEqual(decisions[0]["decision"], "delivered")
        self.assertIn("event_at", decisions[0])
        self.assertIn("detected_at", decisions[0])
        preflights = [r for r in self.ledger()
                      if r["type"] == "preflight"]
        self.assertTrue(preflights and preflights[0]["ok"])
        metrics = self.jsonl("metrics.jsonl")
        self.assertGreaterEqual(len(metrics), 2)
        ages = [m["metrics"]["heartbeat_age_s"] for m in metrics]
        self.assertTrue(any(age is not None and age < 180
                            for age in ages))

    # -- 3: 権限不足検出 ---------------------------------------------------
    def test_permission_missing_blocks_posting_and_recovers(self):
        self.runner.assemble("999")
        self.runner._pipeline.start()
        try:
            self.live.preflight_result = {
                "ok": False,
                "checks": {"bot_token_valid": True,
                           "send_messages": False,
                           "target_channels_registered": True,
                           "vc_connect": True,
                           "consent_role_exists": True,
                           "adult_role_exists": True},
                "missing_by_channel": {TEXT_CHANNEL: ["send_messages"]},
                "voice_missing": []}
            result = self.runner.run_preflight()
            self.assertFalse(result["ok"])
            self.assertEqual(result["blocked_channels"], [TEXT_CHANNEL])
            self.assertIn("text_posting", result["disabled_features"])
            self.runner.submit_event(self.event("e-blocked"))
            time.sleep(0.2)
            self.assertEqual(len(self.transport.requests), 0)
            notifications = self.jsonl("notifications.jsonl")
            self.assertEqual(notifications[-1]["type"],
                             "permission_missing")
            decisions = [r for r in self.ledger()
                         if r["type"] == "decision"]
            self.assertEqual(decisions[-1]["reason"],
                             "permission_missing")

            self.live.preflight_result["ok"] = True
            self.live.preflight_result["checks"]["send_messages"] = True
            self.live.preflight_result["missing_by_channel"] = {}
            result = self.runner.run_preflight()
            self.assertTrue(result["ok"])
            self.assertEqual(result["blocked_channels"], [])
            self.assertEqual(self.jsonl("notifications.jsonl")[-1]["type"],
                             "permission_recovered")
            self.runner.submit_event(self.event("e-after"))
            self.wait_posted(1)
        finally:
            self.runner._pipeline.stop()

    # -- 4: heartbeat/metrics間隔 -----------------------------------------
    def test_metrics_interval_and_heartbeat_age(self):
        self.runner.assemble("999")
        self.live.health.record_ready(self.clock[0])
        self.assertTrue(self.runner.tick_metrics())
        self.clock[0] += 30.0
        self.assertFalse(self.runner.tick_metrics())
        self.clock[0] += 31.0
        self.assertTrue(self.runner.tick_metrics())
        metrics = self.jsonl("metrics.jsonl")
        self.assertEqual(len(metrics), 2)
        self.assertEqual(metrics[-1]["metrics"]["heartbeat_age_s"], 61.0)
        self.assertLess(metrics[-1]["metrics"]["heartbeat_age_s"], 180)

    # -- 5: kill switch -----------------------------------------------------
    def test_kill_switch_file_stops_and_resumes_posting(self):
        self.runner.assemble("999")
        self.runner._pipeline.start()
        try:
            self.runner.kill_switch_path.write_text("", encoding="utf-8")
            self.assertTrue(self.runner.sync_kill_switch())
            self.assertTrue(self.runner.status()["kill_switch"])
            self.runner.submit_event(self.event("e-killed"))
            time.sleep(0.3)
            self.assertEqual(len(self.transport.requests), 0)
            decisions = [r for r in self.ledger()
                         if r["type"] == "decision"]
            self.assertEqual(decisions[-1]["decision"], "rejected")
            self.assertEqual(decisions[-1]["reason"], "kill_switch")

            self.runner.kill_switch_path.unlink()
            self.assertFalse(self.runner.sync_kill_switch())
            self.runner.submit_event(self.event("e-resumed"))
            self.wait_posted(1)
        finally:
            self.runner._pipeline.stop()

    # -- 6: 同意付与/撤回＋VCローカル文字起こし ------------------------------
    def test_consent_grant_revoke_and_local_transcription(self):
        self.runner.assemble("999")
        pcm = b"\x01\x00\x01\x00" * 4800  # 0.1秒の48kHz stereo PCM16
        # 同意なし: バッファへ入らず、文字起こしも残らない。
        self.runner._voice_buffer.write_pcm(
            "user-1", pcm, self.clock[0])
        self.assertEqual(
            self.runner.flush_voice(self.clock[0] + 5.0), 0)
        self.assertEqual(self.jsonl("transcripts.jsonl"), [])

        # 付与後: 同意者だけが対象になり、ローカル文字起こしが得られる。
        self.runner.grant_consent("user-1", now=self.clock[0] - 10.0)
        self.assertTrue(self.runner.is_consented("user-1"))
        self.runner._voice_buffer.write_pcm(
            "user-1", pcm, self.clock[0])
        self.assertEqual(
            self.runner.flush_voice(self.clock[0] + 5.0), 1)
        transcripts = self.jsonl("transcripts.jsonl")
        self.assertEqual(len(transcripts), 1)
        self.assertEqual(transcripts[0]["text"], "synthetic transcript")
        self.assertEqual(transcripts[0]["speaker_id"], "user-1")

        # 撤回: 溜まっている分も即座に消え、以後の音声も対象外。
        self.runner._voice_buffer.write_pcm(
            "user-1", pcm, self.clock[0] + 10.0)
        self.runner.revoke_consent("user-1", now=self.clock[0] + 11.0)
        self.assertFalse(self.runner.is_consented("user-1"))
        self.assertEqual(
            self.runner._voice_buffer.stats()["buffered_speakers"], 0)
        self.runner._voice_buffer.write_pcm(
            "user-1", pcm, self.clock[0] + 12.0)
        self.assertEqual(
            self.runner.flush_voice(self.clock[0] + 20.0), 0)
        # 撤回で過去文字起こし記録も消える（本文は生バイトにも残らない）。
        self.assertEqual(self.jsonl("transcripts.jsonl"), [])
        raw = (self.state_dir / "transcripts.jsonl").read_bytes()
        self.assertNotIn(b"synthetic transcript", raw)
        types = [r["type"] for r in self.ledger()]
        self.assertIn("consent_grant", types)
        self.assertIn("consent_revoke", types)
        self.assertIn("voice_transcribed", types)

    def test_vc_disabled_without_transcriber_model(self):
        self.runner.transcriber = None
        self.runner.environ = {}
        self.runner._env = {}
        self.runner.assemble("999")
        result = self.runner.run_preflight()
        self.assertIn("vc_listening", result["disabled_features"])
        self.assertFalse(
            self.runner.status()["metrics"]["vc_transcription_enabled"])
        pcm = b"\x01\x00\x01\x00" * 4800
        self.runner.grant_consent("user-1", now=self.clock[0] - 10.0)
        self.runner._voice_buffer.write_pcm(
            "user-1", pcm, self.clock[0])
        self.runner.flush_voice(self.clock[0] + 5.0)
        self.assertEqual(self.jsonl("transcripts.jsonl"), [])
        quarantined = [r for r in self.ledger()
                       if r["type"] == "voice_quarantined"]
        self.assertEqual(quarantined[-1]["reason"],
                         "transcriber_unavailable")


class TranscriptDeletionTest(unittest.TestCase):
    """撤回・削除請求・保持期間削除で過去文字起こしが消える配線。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.clock = [1_800_000_000.0]
        self.transport = MockDiscordTransport()
        self.live = FakeLiveAdapter(self.transport,
                                    lambda: self.clock[0])
        self.members = {
            "user-1": (frozenset({CONSENT_ROLE, ADULT_ROLE}), True),
            "user-2": (frozenset({CONSENT_ROLE, ADULT_ROLE}), True),
        }
        config = VerificationConfig(
            tenant_id="tenant-a", db_path=str(root / "edge.db"),
            state_dir=str(root / "verification"), guild_id="555",
            text_channel_ids=(TEXT_CHANNEL,),
            voice_channel_id=VOICE_CHANNEL,
            consent_role_id=CONSENT_ROLE, adult_role_id=ADULT_ROLE,
            verify_public_key=PUBLIC_KEY_HEX, core_port=8443,
            core_use_tls=True)
        self.runner = VerificationRunner(
            config, environ={"AI_RESIDENT_TENANT_TOKEN": "synthetic"},
            core=FakeCore(), transport=self.transport,
            live_adapter=self.live, transcriber=FakeTranscriber(),
            session_checker=healthy_session,
            member_info=lambda uid: self.members.get(
                uid, (frozenset(), False)),
            now_fn=lambda: self.clock[0])
        self.state_dir = root / "verification"
        self.transcripts_path = self.state_dir / "transcripts.jsonl"
        self.runner.assemble("999")

    def seed(self):
        """user-1/user-2 の過去記録を直接置く（本文マーカー付き）。"""
        self.runner._transcripts.append({
            "at": self.clock[0] - 100.0, "request_id": "r1",
            "speaker_id": "user-1", "channel_id": VOICE_CHANNEL,
            "text": "USER1-SECRET-TEXT", "speech_seconds": 1.0})
        self.runner._transcripts.append({
            "at": self.clock[0] - 90.0, "request_id": "r2",
            "speaker_id": "user-2", "channel_id": VOICE_CHANNEL,
            "text": "USER2-KEEP-TEXT", "speech_seconds": 1.0})
        self.runner._transcripts.append({
            "at": self.clock[0] - 80.0, "request_id": "r3",
            "speaker_id": "user-1", "channel_id": VOICE_CHANNEL,
            "text": "USER1-SECOND-TEXT", "speech_seconds": 1.0})
        return self.transcripts_path.read_bytes()

    def test_revoke_deletes_only_target_past_transcripts(self):
        before = self.seed()
        other_line = [line for line in before.splitlines(keepends=True)
                      if b"USER2-KEEP-TEXT" in line]
        self.runner.grant_consent("user-1", now=self.clock[0] - 200.0)
        # 記憶内の音声分も撤回で消え、text分は残る（kind列）。
        self.runner._memory.record(
            TEXT_CHANNEL, "user-1", "USER1-VOICE-MEMORY", self.clock[0],
            kind="voice_transcript")
        self.runner._memory.record(
            TEXT_CHANNEL, "user-1", "USER1-TEXT-MEMORY", self.clock[0],
            kind="text")
        deleted = self.runner.revoke_consent(
            "user-1", now=self.clock[0])
        # transcripts.jsonl 2件＋記憶内音声分1件。
        self.assertEqual(deleted, 3)
        self.assertEqual(
            self.runner._memory.count_user_kind(
                "user-1", "voice_transcript"), 0)
        self.assertEqual(
            self.runner._memory.count_user_kind("user-1", "text"), 1)
        raw = self.transcripts_path.read_bytes()
        self.assertNotIn(b"USER1-SECRET-TEXT", raw)
        self.assertNotIn(b"USER1-SECOND-TEXT", raw)
        # 他者行は生バイトのまま不変。
        self.assertEqual(raw, other_line[0])
        self.assertFalse(self.runner.is_consented("user-1"))
        # 対象なしの再撤回はファイルへ触らない。
        self.assertEqual(
            self.runner.revoke_consent("user-1", now=self.clock[0] + 1),
            0)
        self.assertEqual(self.transcripts_path.read_bytes(), raw)

    def test_member_deletion_erases_memory_and_transcripts(self):
        self.seed()
        self.runner.grant_consent("user-1", now=self.clock[0] - 200.0)
        self.runner._memory.record(
            TEXT_CHANNEL, "user-1", "USER1-MEMORY-TEXT", self.clock[0])
        self.runner._memory.record(
            TEXT_CHANNEL, "user-2", "USER2-MEMORY-TEXT", self.clock[0])
        result = self.runner.request_member_deletion(
            "user-1", now=self.clock[0])
        self.assertEqual(result["status"], "completed")
        # 記憶1件＋文字起こし2件。
        self.assertEqual(result["deleted_count"], 3)
        raw = self.transcripts_path.read_bytes()
        self.assertNotIn(b"USER1-SECRET-TEXT", raw)
        self.assertIn(b"USER2-KEEP-TEXT", raw)
        self.assertEqual(self.runner._memory.count_user("user-1"), 0)
        self.assertEqual(self.runner._memory.count_user("user-2"), 1)
        self.assertFalse(self.runner.is_consented("user-1"))
        # 台帳に件数だけ残り、本文は残らない。
        ledger_raw = (self.state_dir
                      / "verification-ledger.jsonl").read_bytes()
        self.assertIn(b"member_deletion", ledger_raw)
        self.assertNotIn(b"USER1-SECRET-TEXT", ledger_raw)

    def test_retention_sweep_purges_expired_transcripts(self):
        day = 86400.0
        self.runner._transcripts.append({
            "at": self.clock[0] - 181 * day, "request_id": "old",
            "speaker_id": "user-1", "channel_id": VOICE_CHANNEL,
            "text": "OLD-EXPIRED-TEXT", "speech_seconds": 1.0})
        self.runner._transcripts.append({
            "at": self.clock[0] - 180 * day, "request_id": "boundary",
            "speaker_id": "user-1", "channel_id": VOICE_CHANNEL,
            "text": "BOUNDARY-KEEP-TEXT", "speech_seconds": 1.0})
        report = self.runner.run_retention_sweep(now=self.clock[0])
        self.assertEqual(report["transcripts_deleted"], 1)
        raw = self.transcripts_path.read_bytes()
        self.assertNotIn(b"OLD-EXPIRED-TEXT", raw)
        self.assertIn(b"BOUNDARY-KEEP-TEXT", raw)


if __name__ == "__main__":
    unittest.main()
