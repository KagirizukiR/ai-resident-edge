"""同意導線と顧客向け状態表示の入口配線テスト。

実Discord接続・実Coreは使わない。同意操作は合成イベント
（ボタン/リアクション/コマンド）、ロール要求はモックegress、
使用量はCoreクライアントのスタブで固定する。
"""
import asyncio
import hashlib
import http.client
import json
import sqlite3
import tempfile
import threading
import unittest
from types import SimpleNamespace

from edge.consent import ConsentStore
from edge.consent_flow import ConsentFlow, extract_consent_candidates
from edge.discord_live import (DiscordLiveAdapter, DiscordLiveConfig,
                               consent_reply_text, normalize_interaction,
                               normalize_reaction)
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
GUIDE = "c-consent"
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
        "consent_guide": {"channel_id": GUIDE},
        "status": {"enabled": True, "host": "127.0.0.1", "port": 0},
        "worker": {"pending_interval_seconds": 0.5,
                   "heartbeat_interval_seconds": 0.5,
                   "tick_seconds": 0.1},
    }
    edge.update(edge_over)
    return {"tenant_id": "tenant-consent-test", "edge": edge}


class FakeVad:
    def speech_timestamps(self, samples, sample_rate):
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


class TestExtractCandidates(unittest.TestCase):
    def _event(self, **over):
        event = {"event_id": "e1", "channel_id": GUIDE,
                 "author_id": "u1", "created_at": BASE}
        event.update(over)
        return event

    def test_button_reaction_command_variants(self):
        cases = [
            ({"kind": "button", "custom_id": "consent:grant"},
             "grant", "button"),
            ({"kind": "interaction", "custom_id": "consent:revoke"},
             "revoke", "button"),
            ({"kind": "reaction_add", "emoji": "✅"},
             "grant", "reaction"),
            ({"kind": "reaction_add", "emoji": "🚫"},
             "revoke", "reaction"),
            ({"kind": "reaction_remove", "emoji": "✅"},
             "revoke", "reaction"),
            ({"kind": "command", "text": "/consent grant"},
             "grant", "command"),
            ({"kind": "message", "text": " /consent revoke "},
             "revoke", "command"),
        ]
        for over, action, source in cases:
            found = extract_consent_candidates(
                self._event(**over), guide_channel_id=GUIDE)
            self.assertEqual(len(found), 1, over)
            self.assertEqual(found[0].action, action)
            self.assertEqual(found[0].source_kind, source)
            self.assertEqual(found[0].created_at, BASE)

    def test_non_explicit_or_outside_guide_is_ignored(self):
        cases = [
            {"kind": "message", "text": "同意します"},
            {"kind": "message", "text": "/consent grant please"},
            {"kind": "reaction_remove", "emoji": "🚫"},
            {"kind": "button", "custom_id": "other:grant"},
            {"kind": "button", "custom_id": "consent:grant",
             "channel_id": "c1"},
            {"kind": "button", "custom_id": "consent:grant",
             "is_bot": True},
            {"kind": "button", "custom_id": "consent:grant",
             "author_id": "self"},
        ]
        for over in cases:
            self.assertEqual(extract_consent_candidates(
                self._event(**over), guide_channel_id=GUIDE,
                self_author_id="self"), [], over)
        self.assertEqual(extract_consent_candidates(
            self._event(kind="button", custom_id="consent:grant"),
            guide_channel_id=""), [])

    def test_normalize_interaction_and_reaction(self):
        interaction = SimpleNamespace(
            id=111, data={"custom_id": "consent:grant"},
            user=SimpleNamespace(id=222, bot=False),
            channel=SimpleNamespace(id=333), created_at=BASE)
        event = normalize_interaction(interaction)
        self.assertEqual(event["kind"], "button")
        self.assertEqual(event["custom_id"], "consent:grant")
        self.assertEqual(event["author_id"], "222")
        self.assertEqual(event["channel_id"], "333")
        payload = SimpleNamespace(
            emoji=SimpleNamespace(name="✅"), user_id=222,
            channel_id=333, message_id=444)
        event = normalize_reaction(payload)
        self.assertEqual(event["kind"], "reaction_add")
        self.assertEqual(event["emoji"], "✅")
        self.assertIn("444:222", event["event_id"])
        removed = normalize_reaction(payload, removed=True)
        self.assertEqual(removed["kind"], "reaction_remove")
        self.assertNotEqual(event["event_id"], removed["event_id"])

    def test_consent_reply_text(self):
        self.assertIn("同意を受け付け", consent_reply_text(
            {"status": "granted"}))
        self.assertIn("撤回", consent_reply_text({"status": "revoked"}))
        self.assertIn("18歳以上", consent_reply_text(
            {"status": "rejected_adult_not_confirmed"}))

    def test_role_request_off_loop_thread(self):
        # Gatewayループを別スレッドで回し、同期面からロール付与する。
        added = []

        class FakeMember:
            async def add_roles(self, role, reason=None):
                added.append((role, reason))

            async def remove_roles(self, role, reason=None):
                added.append(("removed", role, reason))

        class FakeGuild:
            def get_role(self, role_id):
                return f"role-{role_id}"

            def get_member(self, user_id):
                return FakeMember()

        loop = asyncio.new_event_loop()
        thread = threading.Thread(target=loop.run_forever, daemon=True)
        thread.start()
        try:
            adapter = DiscordLiveAdapter(
                config=DiscordLiveConfig(guild_id="123"),
                on_event=lambda event: None)
            adapter._client = SimpleNamespace(
                loop=loop, get_guild=lambda guild_id: FakeGuild())
            result = adapter.role_request({
                "action": "grant_role", "user_id": "456",
                "role_id": "789"})
            self.assertTrue(result["ok"])
            self.assertEqual(added, [("role-789", "voice consent grant")])
        finally:
            loop.call_soon_threadsafe(loop.stop)
            thread.join(timeout=5)
            loop.close()


class TestConsentFlowUnit(unittest.TestCase):
    def test_role_failure_keeps_record_and_adult_gate(self):
        consent = ConsentStore()
        requests = []

        def failing_egress(request):
            requests.append(request)
            raise RuntimeError("discord unavailable")

        flow = ConsentFlow(
            guide_channel_id=GUIDE, consent_role_id=CONSENT_ROLE,
            consent=consent,
            member_info=lambda event, user_id: (frozenset(), True),
            role_egress=failing_egress)
        result = flow.handle(
            {"event_id": "e1", "channel_id": GUIDE, "author_id": "u1",
             "kind": "button", "custom_id": "consent:grant",
             "created_at": BASE}, now=BASE + 5)
        self.assertEqual(result["status"], "granted_role_failed")
        self.assertTrue(result["recorded"])
        # 同意した瞬間（操作時刻）が保存される。
        self.assertEqual(consent.history("u1", "voice_transcription"),
                         [{"action": "grant", "at": BASE}])
        self.assertEqual(requests[0]["action"], "grant_role")
        self.assertEqual(requests[0]["role_id"], CONSENT_ROLE)
        consent.close()


class TestEntryWiring(unittest.TestCase):
    def _build(self, tmp, logs, members):
        asr = FakeAsr()
        service = build_edge_service(
            make_config(tmp), environ=ENV, log=logs.append,
            transcriber=LocalTranscriber(FakeVad(), asr),
            member_info=member_info_factory(members))
        return service, asr

    def test_check_settings_and_validation(self):
        with tempfile.TemporaryDirectory() as tmp:
            status = check_service("edge", make_config(tmp), environ=ENV)
            self.assertTrue(status["consent_guide_enabled"], status)
            self.assertEqual(status["consent_guide_channel_id"], GUIDE)
            self.assertTrue(status["status_enabled"])
            self.assertEqual(status["status_host"], "127.0.0.1")
            self.assertNotIn("test-tenant-token-value",
                             json.dumps(status))
            no_guide = make_config(tmp, consent_guide={})
            status = check_service("edge", no_guide, environ=ENV)
            self.assertFalse(status["consent_guide_enabled"])
            self.assertEqual(status["consent_guide_disabled_reason"],
                             "consent_guide_channel_missing")
            bad_host = make_config(
                tmp, status={"enabled": True, "host": "0.0.0.0",
                             "port": 8765})
            with self.assertRaises(Exception):
                check_service("edge", bad_host, environ=ENV)
            same = make_config(tmp, consent_guide={
                "channel_id": GUIDE, "grant_command": "/x",
                "revoke_command": "/x"})
            with self.assertRaises(Exception):
                check_service("edge", same, environ=ENV)

    def test_consent_round_trip_and_status_http(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            members = {
                "user-1": (frozenset({ADULT_ROLE}), True),
                "user-minor": (frozenset(), False),
            }
            service, asr = self._build(tmp, logs, members)
            metering = []

            def _reserve(**kw):
                metering.append(("reserve", kw))
                return {"accepted": True, "status": "reserved",
                        "reserved_transcribe_minutes":
                            kw["estimated_minutes"],
                        "remaining_transcribe_minutes": 60.0}

            def _settle(**kw):
                metering.append(("settle", kw))
                return {"accepted": True, "status": "settled",
                        "transcribe_minutes": kw["minutes"],
                        "reserved_transcribe_minutes": 0.0,
                        "remaining_transcribe_minutes": 60.0}

            service.core_client.reserve_transcription = _reserve
            service.core_client.settle_transcription = _settle
            service.core_client.release_transcription = \
                lambda **kw: {"accepted": True, "status": "released"}
            service.start()
            try:
                events = [e["event"] for e in logs]
                self.assertIn("edge.consent_guide.enabled", events)
                self.assertIn("edge.status.listening", events)
                status_url = service.status()["customer_status"]["url"]
                self.assertTrue(status_url.startswith(
                    "http://127.0.0.1:"), status_url)
                port = service.status()["customer_status"]["port"]
                self.assertGreater(port, 0)

                # 未成年（成人確認なし）の付与は記録もロール要求もなし。
                result = service.handle_consent_event({
                    "event_id": "evt-minor", "channel_id": GUIDE,
                    "author_id": "user-minor", "kind": "command",
                    "text": "/consent grant", "created_at": BASE},
                    now=BASE)
                self.assertEqual(result["status"],
                                 "rejected_adult_not_confirmed")
                self.assertFalse(service.is_voice_consented("user-minor"))
                self.assertEqual(
                    service.consent.count_user("user-minor"), 0)

                # ボタン付与: SQL記録（操作時刻）→モックロール要求。
                grant_event = {
                    "event_id": "evt-grant-1", "channel_id": GUIDE,
                    "author_id": "user-1", "kind": "button",
                    "custom_id": "consent:grant", "created_at": BASE}
                result = service.handle_consent_event(
                    grant_event, now=BASE + 3)
                self.assertEqual(result["status"], "granted")
                self.assertEqual(result["role"]["status"],
                                 "mock_requested")
                self.assertTrue(service.is_voice_consented("user-1"))
                conn = sqlite3.connect(f"{tmp}/edge.db")
                try:
                    rows = conn.execute(
                        "SELECT action, at FROM consent"
                        " WHERE user_id = ? ORDER BY id",
                        ("user-1",)).fetchall()
                finally:
                    conn.close()
                self.assertEqual(rows, [("grant", BASE)])
                with open(service.mock_role_sink_path,
                          encoding="utf-8") as fh:
                    role_records = [json.loads(line) for line in fh]
                self.assertEqual(len(role_records), 1)
                self.assertEqual(role_records[0]["action"], "grant_role")
                self.assertEqual(role_records[0]["role_id"], CONSENT_ROLE)
                # モックロール状態が写り、音声対象になる。
                roles, adult = service._member_info("user-1")
                self.assertIn(CONSENT_ROLE, roles)
                self.assertTrue(adult)

                # 同じイベントの再配送は冪等に落ちる。
                again = service.handle_consent_event(
                    grant_event, now=BASE + 4)
                self.assertEqual(again["status"], "duplicate_event")
                self.assertEqual(service.consent.count_user("user-1"), 1)

                # 同意後の発話: 開始前予約→文字起こし→実分数精算。
                service.submit_voice_pcm("user-1", PCM, now=BASE + 10)
                self.assertEqual(service.flush_voice(BASE + 15), 1)
                self.assertEqual(asr.calls, 1)
                self.assertEqual([kind for kind, _kw in metering],
                                 ["reserve", "settle"])
                self.assertGreater(
                    metering[0][1]["estimated_minutes"], 0)
                self.assertGreater(metering[1][1]["minutes"], 0)
                self.assertEqual(
                    metering[0][1]["request_id"],
                    metering[1][1]["request_id"])

                # 状態表示: 使用量スタブあり。本文・秘密・内部原価なし。
                service.core_client.health = lambda: True
                service.core_client.fetch_customer_usage = lambda: {
                    "generations": 12, "reserved_generations": 1,
                    "transcribe_minutes": 3.5,
                    "reserved_transcribe_minutes": 0.5,
                    "estimated_yen": 999,
                    "limits": {"generations_per_month": 100,
                               "transcribe_minutes_per_month": 60.0}}
                service._usage_cache = None
                payload = self._get_json(port, "/status.json")
                self.assertEqual(payload["overall"], "degraded")
                self.assertIn("egress_mock", payload["reasons"])
                self.assertFalse(payload["kill_switch"]["stopped"])
                usage = payload["usage"]
                self.assertTrue(usage["available"])
                self.assertEqual(usage["generations"]["used"], 12)
                self.assertEqual(usage["generations"]["remaining"], 87)
                self.assertEqual(
                    usage["transcribe_minutes"]["remaining"], 56.0)
                self.assertEqual(payload["consent"]["granted"], 1)
                self.assertEqual(payload["consent"]["rejected_adult"], 1)
                dumped = json.dumps(payload)
                self.assertNotIn("test-tenant-token-value", dumped)
                self.assertNotIn("estimated_yen", dumped)
                self.assertNotIn("synthetic transcript", dumped)
                self.assertEqual(self._request(port, "POST",
                                               "/status.json"), 405)
                self.assertEqual(self._get_json(port, "/healthz"),
                                 {"ok": True})

                # kill switch反映: 全体が stopped になる。
                service.guard.set_kill_switch(True)
                payload = self._get_json(port, "/status.json")
                self.assertEqual(payload["overall"], "stopped")
                self.assertTrue(payload["kill_switch"]["stopped"])
                service.guard.set_kill_switch(False)

                # 撤回: 溜まった音声を即消去し、ロール剥奪を要求。
                service.submit_voice_pcm("user-1", PCM, now=BASE + 20)
                self.assertEqual(
                    service.voice_buffer.stats()["buffered_speakers"], 1)
                result = service.handle_consent_event({
                    "event_id": "evt-revoke-1", "channel_id": GUIDE,
                    "author_id": "user-1", "kind": "reaction_add",
                    "emoji": "🚫", "created_at": BASE + 21},
                    now=BASE + 21)
                self.assertEqual(result["status"], "revoked")
                self.assertTrue(result["buffer_dropped"])
                self.assertFalse(service.is_voice_consented("user-1"))
                self.assertEqual(
                    service.voice_buffer.stats()["buffered_speakers"], 0)
                roles, _adult = service._member_info("user-1")
                self.assertNotIn(CONSENT_ROLE, roles)
                service.submit_voice_pcm("user-1", PCM, now=BASE + 22)
                self.assertEqual(service.flush_voice(BASE + 30), 0)
                self.assertEqual(asr.calls, 1)
                history = service.consent.history(
                    "user-1", "voice_transcription")
                self.assertEqual([h["action"] for h in history],
                                 ["grant", "revoke"])
                with open(service.mock_role_sink_path,
                          encoding="utf-8") as fh:
                    role_records = [json.loads(line) for line in fh]
                self.assertEqual([r["action"] for r in role_records],
                                 ["grant_role", "revoke_role"])
                # 本文はログへ出ない。
                self.assertNotIn("synthetic transcript",
                                 json.dumps(logs))
            finally:
                service.stop()

    def test_status_usage_unavailable_is_visible(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            service, _asr = self._build(tmp, logs, {})
            service.start()
            try:
                payload = service.customer_status()
                self.assertFalse(payload["usage"]["available"])
                self.assertTrue(payload["usage"]["error"])
                self.assertIn("usage_unavailable", payload["reasons"])
                self.assertEqual(payload["overall"], "degraded")
            finally:
                service.stop()

    @staticmethod
    def _get_json(port, path):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            conn.request("GET", path)
            response = conn.getresponse()
            body = response.read()
            assert response.status == 200, (path, response.status, body)
            return json.loads(body.decode("utf-8"))
        finally:
            conn.close()

    @staticmethod
    def _request(port, method, path):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            conn.request(method, path, body=b"{}")
            response = conn.getresponse()
            response.read()
            return response.status
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
