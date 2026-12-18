"""edge.discord_live の単体テスト。トークンも実接続も使わない。"""
from __future__ import annotations

import asyncio
import io
import json
import os
import sys
import unittest
import urllib.error
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from edge.discord_adapter import (DiscordSendRequest,
                                  DiscordTransportError, MentionPolicy,
                                  make_sender)
from edge.discord_live import (DISCORD_CURRENT_USER_URL, HAS_DISCORD,
                               INTENT_SPEC, PCM_BYTES_PER_SECOND,
                               ConsentVoiceBuffer, DiscordLiveAdapter,
                               DiscordLiveConfig, DiscordLiveTransport,
                               GatewayHealth, build_intents,
                               check_bot_session, evaluate_permissions,
                               make_voice_sink, normalize_message,
                               permissions_from_discord)
from edge.voice import VoicePipeline


def fake_message(**overrides):
    message = SimpleNamespace(
        id=111,
        channel=SimpleNamespace(id=222),
        author=SimpleNamespace(id=333, bot=False),
        content="こんにちは",
        created_at=datetime(2026, 12, 17, tzinfo=timezone.utc),
        mentions=[SimpleNamespace(id=999)],
        reference=SimpleNamespace(resolved=SimpleNamespace(
            id=100, author=SimpleNamespace(id=999))),
    )
    for key, value in overrides.items():
        setattr(message, key, value)
    return message


class NormalizeMessageTests(unittest.TestCase):
    def test_normalize_message_shape(self):
        event = normalize_message(fake_message(), self_author_id="999")
        self.assertEqual(event["event_id"], "111")
        self.assertEqual(event["channel_id"], "222")
        self.assertEqual(event["author_id"], "333")
        self.assertEqual(event["text"], "こんにちは")
        self.assertTrue(event["mentions_self"])
        self.assertTrue(event["reply_to_self"])
        self.assertEqual(event["reply_to"], "100")
        self.assertFalse(event["is_bot"])

    def test_normalize_without_reference_or_mentions(self):
        event = normalize_message(
            fake_message(mentions=[], reference=None),
            self_author_id="999")
        self.assertFalse(event["mentions_self"])
        self.assertFalse(event["reply_to_self"])
        self.assertIsNone(event["reply_to"])


class ConfigAndIntentsTests(unittest.TestCase):
    def test_token_read_from_env_only(self):
        config = DiscordLiveConfig()
        self.assertEqual(
            config.read_token({"AI_RESIDENT_DISCORD_TOKEN": " dummy "}),
            "dummy")
        with self.assertRaises(RuntimeError):
            config.read_token({})

    def test_intent_spec_minimal(self):
        self.assertTrue(INTENT_SPEC["message_content"])
        self.assertTrue(INTENT_SPEC["members"])
        self.assertFalse(INTENT_SPEC["presences"])
        intents = build_intents()
        if HAS_DISCORD:
            self.assertTrue(intents.message_content)
            self.assertFalse(intents.presences)
        else:
            self.assertEqual(intents, INTENT_SPEC)


class PreflightTests(unittest.TestCase):
    def test_evaluate_permissions_ok(self):
        result = evaluate_permissions(
            {"222": {"view_channel", "send_messages",
                     "read_message_history"}},
            {"view_channel", "connect"},
            consent_role_exists=True, adult_role_exists=True,
            token_valid=True)
        self.assertTrue(result["ok"])
        self.assertTrue(result["checks"]["adult_role_exists"])

    def test_evaluate_permissions_missing_visible(self):
        result = evaluate_permissions(
            {"222": {"view_channel"}}, {"view_channel"},
            consent_role_exists=False, adult_role_exists=False,
            token_valid=False)
        self.assertFalse(result["ok"])
        self.assertFalse(result["checks"]["adult_role_exists"])
        self.assertEqual(result["missing_by_channel"]["222"],
                         ["send_messages", "read_message_history"])
        self.assertEqual(result["voice_missing"], ["connect"])
        self.assertFalse(result["checks"]["consent_role_exists"])

    def test_adult_role_unset_not_in_checks(self):
        # 未設定の必須化はoffline/verification層。text専用経路の
        # evaluate_permissions自体はadult判定を含めない。
        result = evaluate_permissions(
            {"222": {"view_channel", "send_messages",
                     "read_message_history"}},
            {"view_channel", "connect"},
            consent_role_exists=True, token_valid=True)
        self.assertTrue(result["ok"])
        self.assertNotIn("adult_role_exists", result["checks"])

    def test_adapter_preflight_adult_role_nonexistent(self):
        guild = SimpleNamespace(
            me=SimpleNamespace(guild_permissions=SimpleNamespace(
                manage_roles=True)),
            get_role=lambda role_id: object()
            if role_id == 333 else None)
        channel = SimpleNamespace(
            guild=guild,
            permissions_for=lambda me: SimpleNamespace(
                view_channel=True, send_messages=True,
                read_message_history=True, connect=True))
        adapter = DiscordLiveAdapter(
            config=DiscordLiveConfig(
                guild_id="555", text_channel_ids=("222",),
                voice_channel_id="222", consent_role_id="333",
                adult_role_id="444"),
            on_event=lambda event: None)
        adapter._client = SimpleNamespace(
            user=SimpleNamespace(id=999),
            get_channel=lambda channel_id: channel,
            get_guild=lambda guild_id: guild)
        result = adapter.preflight()
        self.assertTrue(result["checks"]["consent_role_exists"])
        self.assertFalse(result["checks"]["adult_role_exists"])
        self.assertFalse(result["ok"])

    def test_no_channels_is_not_ok(self):
        result = evaluate_permissions({}, None)
        self.assertFalse(result["ok"])
        self.assertFalse(result["checks"]["send_messages"])

    def test_permissions_from_discord_attrs(self):
        perms = SimpleNamespace(view_channel=True, send_messages=True,
                                read_message_history=False, connect=True)
        self.assertEqual(permissions_from_discord(perms),
                         {"view_channel", "send_messages", "connect"})


class GatewayHealthTests(unittest.TestCase):
    def test_health_stale_and_metrics(self):
        health = GatewayHealth(stale_after_seconds=90)
        self.assertFalse(health.status(1000.0)["connected"])
        health.record_ready(1000.0)
        health.record_heartbeat(1030.0, latency_seconds=0.05)
        self.assertTrue(health.status(1060.0)["connected"])
        self.assertFalse(health.status(1200.0)["connected"])
        self.assertEqual(health.metrics(1060.0)["discord_disconnects"], 0)
        health.record_disconnect()
        self.assertEqual(health.status(1060.0)["disconnects"], 1)


class FakeChannel:
    def __init__(self, fail_status=None):
        self.sent = []
        self.fail_status = fail_status

    async def send(self, content, **kwargs):
        if self.fail_status is not None:
            error = Exception("send failed")
            error.status = self.fail_status
            error.retry_after = 2.5
            raise error
        self.sent.append((content, kwargs))
        return SimpleNamespace(id=555)


class TransportTests(unittest.TestCase):
    def make_transport(self, channel):
        client = SimpleNamespace(
            get_channel=lambda cid: channel,
            fetch_channel=None)
        return DiscordLiveTransport(lambda: client, lambda: None)

    def test_send_async_with_nonce_and_reply(self):
        channel = FakeChannel()
        transport = self.make_transport(channel)
        request = DiscordSendRequest(
            channel_id="222", content="返信", reply_to_message_id="100",
            nonce="x" * 40)
        result = asyncio.run(transport.send_message_async(request))
        self.assertEqual(result.message_id, "555")
        content, kwargs = channel.sent[0]
        self.assertEqual(content, "返信")
        self.assertEqual(len(kwargs["nonce"]), 25)
        self.assertIn("reference", kwargs)

    def _allowed_mentions_dict(self, kwargs):
        value = kwargs["allowed_mentions"]
        # discord.py導入時はAllowedMentions、未導入時はpayload dict。
        # discord.py 2.7.1のto_dict()はreplied_user=Falseを省略する
        # ため、属性から補って抑制状態そのものをassertする。
        if hasattr(value, "to_dict"):
            result = value.to_dict()
            result.setdefault("replied_user", value.replied_user)
            return result
        return value

    def test_send_suppresses_mentions_by_default(self):
        # 生成文に全体・ロール・ユーザーメンションが混入しても
        # 通知は飛ばない。本文自体は書き換えない。返信先本人への
        # 通知も従来（未指定時）と同挙動でなし。
        channel = FakeChannel()
        transport = self.make_transport(channel)
        text = "@everyone @here <@&444> <@555> お知らせ"
        request = DiscordSendRequest(
            channel_id="222", content=text,
            reply_to_message_id="100", nonce="k1")
        asyncio.run(transport.send_message_async(request))
        content, kwargs = channel.sent[0]
        self.assertEqual(content, text)
        self.assertIn("reference", kwargs)
        self.assertEqual(self._allowed_mentions_dict(kwargs),
                         {"parse": [], "replied_user": False})

    def test_send_normal_text_keeps_existing_shape(self):
        channel = FakeChannel()
        transport = self.make_transport(channel)
        asyncio.run(transport.send_message_async(DiscordSendRequest(
            channel_id="222", content="通常文", nonce="k2")))
        content, kwargs = channel.sent[0]
        self.assertEqual(content, "通常文")
        self.assertNotIn("reference", kwargs)
        self.assertEqual(self._allowed_mentions_dict(kwargs),
                         {"parse": [], "replied_user": False})

    def test_send_explicit_policy_allows_selected_mentions(self):
        channel = FakeChannel()
        transport = self.make_transport(channel)
        request = DiscordSendRequest(
            channel_id="222", content="<@555> 返信",
            reply_to_message_id="100",
            mention_policy=MentionPolicy(users=True,
                                         replied_user=True))
        asyncio.run(transport.send_message_async(request))
        self.assertEqual(
            self._allowed_mentions_dict(channel.sent[0][1]),
            {"parse": ["users"], "replied_user": True})

    def test_send_error_mapping(self):
        # 429はRetry-After待ちのため即時再試行しない（第286波で
        # REST経路と統一。従来はretryable=Trueだった）。
        for status, retryable, reason in (
                (429, False, "rate_limited"),
                (403, False, "missing_permissions"),
                (503, True, "http_503")):
            transport = self.make_transport(FakeChannel(status))
            with self.assertRaises(DiscordTransportError) as caught:
                asyncio.run(transport.send_message_async(
                    DiscordSendRequest(channel_id="222", content="x")))
            self.assertEqual(caught.exception.retryable, retryable)
            self.assertEqual(caught.exception.reason_code, reason)

    def test_sync_send_without_loop_is_retryable_failure(self):
        transport = self.make_transport(FakeChannel())
        with self.assertRaises(DiscordTransportError) as caught:
            transport.send_message(
                DiscordSendRequest(channel_id="222", content="x"))
        self.assertTrue(caught.exception.retryable)

    def test_egress_sender_bridge_shape(self):
        # make_sender 経由で Instruction が transport へ届く形を確認する。
        channel = FakeChannel()
        transport = self.make_transport(channel)
        instruction = SimpleNamespace(
            channel_id="222", text="投稿", reply_to=None,
            action="post", idempotency_key="key-1")
        loop = asyncio.new_event_loop()
        try:
            transport._loop_getter = lambda: loop
            import threading
            thread = threading.Thread(target=loop.run_forever,
                                      daemon=True)
            thread.start()
            make_sender(transport)(instruction)
        finally:
            loop.call_soon_threadsafe(loop.stop)
            thread.join(timeout=5)
            loop.close()
        self.assertEqual(channel.sent[0][0], "投稿")


def make_buffer(segments, *, consented=True, roles=("role-consent",),
                adult=True):
    return ConsentVoiceBuffer(
        channel_id="vc-1", consent_role_id="role-consent",
        consent_checker=lambda uid, scope, at, through: consented,
        member_info=lambda uid: (frozenset(roles), adult),
        on_segment=segments.append,
        silence_gap_seconds=1.0, max_segment_seconds=2.0)


class ConsentVoiceBufferTests(unittest.TestCase):
    def test_consented_speaker_segment_flushed_on_gap(self):
        segments = []
        buffer = make_buffer(segments)
        pcm = b"\x01\x00" * (PCM_BYTES_PER_SECOND // 4)
        buffer.write_pcm("user-1", pcm, now=100.0)
        buffer.write_pcm("user-1", pcm, now=100.5)
        self.assertEqual(buffer.flush_expired(now=102.0), 1)
        self.assertEqual(len(segments), 1)
        self.assertEqual(segments[0].speaker_id, "user-1")
        self.assertAlmostEqual(segments[0].duration_seconds, 1.0)
        self.assertIn("role-consent", segments[0].speaker_roles)

    def test_non_consented_audio_never_buffered(self):
        for kwargs in ({"consented": False}, {"roles": ()},
                       {"adult": False}):
            segments = []
            buffer = make_buffer(segments, **kwargs)
            buffer.write_pcm("user-1", b"\x01" * 1000, now=100.0)
            self.assertEqual(buffer.flush_all(), 0)
            self.assertEqual(segments, [])
            self.assertEqual(buffer.stats()["dropped_packets"], 1)

    def test_consent_revoked_mid_buffer_wipes(self):
        segments = []
        state = {"consented": True}
        buffer = ConsentVoiceBuffer(
            channel_id="vc-1", consent_role_id="role-consent",
            consent_checker=lambda uid, scope, at, through:
                state["consented"],
            member_info=lambda uid: (frozenset({"role-consent"}), True),
            on_segment=segments.append)
        buffer.write_pcm("user-1", b"\x01" * 1000, now=100.0)
        state["consented"] = False
        buffer.write_pcm("user-1", b"\x01" * 1000, now=100.5)
        self.assertEqual(buffer.flush_all(), 0)
        self.assertEqual(segments, [])

    def test_max_segment_flush(self):
        segments = []
        buffer = make_buffer(segments)
        buffer.write_pcm("user-1", b"\x01" * PCM_BYTES_PER_SECOND * 2,
                         now=100.0)
        self.assertEqual(len(segments), 1)
        self.assertAlmostEqual(segments[0].duration_seconds, 2.0)

    def test_sink_write_interface(self):
        segments = []
        buffer = make_buffer(segments)
        sink = make_voice_sink(buffer, clock=lambda: 100.0)
        sink.write(SimpleNamespace(id=777),
                   SimpleNamespace(pcm=b"\x01" * 1000))
        sink.cleanup()
        self.assertEqual(len(segments), 1)
        self.assertEqual(segments[0].speaker_id, "777")

    def test_segment_passes_voice_pipeline_gate(self):
        segments = []
        buffer = make_buffer(segments)
        buffer.write_pcm("user-1", b"\x01" * 1000, now=100.0)
        buffer.flush_all()
        pipeline = VoicePipeline(
            lambda uid, scope, at, through: True,
            consent_role_id="role-consent",
            allowed_channels={"vc-1"})
        result = pipeline.process(segments[0], now=101.0)
        self.assertEqual(result.status, "accepted")


class AdapterTests(unittest.TestCase):
    def test_adapter_without_token_or_lib_does_not_connect(self):
        adapter = DiscordLiveAdapter(
            config=DiscordLiveConfig(), on_event=lambda event: None)
        self.assertIsNone(adapter.client)
        result = adapter.preflight()
        self.assertFalse(result["ok"])
        with self.assertRaises(RuntimeError):
            asyncio.run(adapter.start(environ={}))

    def test_no_token_value_in_config_repr(self):
        config = DiscordLiveConfig()
        self.assertNotIn("dummy", repr(config))
        os.environ.pop("AI_RESIDENT_DISCORD_TOKEN", None)


class BotSessionHealthTests(unittest.TestCase):
    """セッション確認は接続境界だけが行い、toolは送信能力を持たない。"""

    def test_no_token_does_not_open_connection(self):
        def opener(request, timeout=None):
            raise AssertionError("must not connect without a token")

        result = check_bot_session(environ={}, opener=opener)
        self.assertEqual(result.exit_code, 2)
        self.assertEqual(result.payload["status"], "no_token")
        self.assertTrue(result.payload["portal_login_needed"])

    def test_healthy_uses_fixed_url_and_hides_token(self):
        seen = {}

        def opener(request, timeout=None):
            seen["url"] = request.full_url
            seen["authorization"] = request.get_header("Authorization")
            body = json.dumps(
                {"id": "999", "username": "synthetic-bot"}).encode()
            return io.BytesIO(body)

        result = check_bot_session(
            environ={"AI_RESIDENT_DISCORD_TOKEN": " dummy "},
            opener=opener)
        self.assertEqual(result.exit_code, 0)
        self.assertEqual(seen["url"], DISCORD_CURRENT_USER_URL)
        self.assertEqual(seen["authorization"], "Bot dummy")
        self.assertEqual(result.payload["bot_id"], "999")
        self.assertNotIn("dummy", json.dumps(result.payload))

    def test_http_error_and_network_error_classification(self):
        def unauthorized(request, timeout=None):
            raise urllib.error.HTTPError(
                request.full_url, 401, "unauthorized", None, None)

        result = check_bot_session(
            environ={"AI_RESIDENT_DISCORD_TOKEN": "dummy"},
            opener=unauthorized)
        self.assertEqual(result.exit_code, 3)
        self.assertEqual(result.payload,
                         {"status": "api_error", "http": 401,
                          "portal_login_needed": True})

        def unreachable(request, timeout=None):
            raise urllib.error.URLError("synthetic failure")

        result = check_bot_session(
            environ={"AI_RESIDENT_DISCORD_TOKEN": "dummy"},
            opener=unreachable)
        self.assertEqual(result.exit_code, 3)
        self.assertEqual(result.payload["status"], "network_error")
        self.assertNotIn("dummy", json.dumps(result.payload))

    def test_tool_holds_no_network_capability(self):
        tool = (Path(__file__).resolve().parents[2]
                / "tools" / "discord_session_health.py")
        if not tool.exists():  # edge単体ツリーにはtoolsが無い
            self.skipTest("tools not present in this tree")
        source = tool.read_text(encoding="utf-8")
        for forbidden in ("urllib", "socket", "http.client", "requests"):
            self.assertNotIn(forbidden, source)
        self.assertIn("check_bot_session", source)


if __name__ == "__main__":
    unittest.main()
