"""live_preflight単体テスト。実Discord接続・実トークンは使わない。"""
import asyncio
import time
import unittest

from edge.discord_adapter import DiscordSendResult
from edge.discord_live import BotSessionHealth, GatewayHealth
from integration.live_preflight import (PROBE_TEXT,
                                        classify_gateway_error,
                                        live_round, offline_preflight,
                                        online_preflight)
from integration.verification_runner import VerificationConfig

GUILD = "1583234424588206122"
TEXT = "1583235196298465300"
NOTE = "1583235478528987157"
GUIDE = "1583235867827241011"
VOICE = "1583236085956214885"
ROLE = "1583236527498993815"
ADULT = "444444444444444444"  # 合成ID（実ロールではない）
ENV = {"AI_RESIDENT_DISCORD_TOKEN": "test-only-dummy",
       "AI_RESIDENT_TENANT_TOKEN": "test-only-tenant",
       "AI_RESIDENT_VERIFY_PUBLIC_KEY": "ab" * 32}


def config(**overrides):
    edge = {
        "db_path": "data/edge.db",
        "consent_role_id": ROLE,
        "tenant_token": "env:AI_RESIDENT_TENANT_TOKEN",
        "verify_public_key": "env:AI_RESIDENT_VERIFY_PUBLIC_KEY",
        "channels": [{"channel_id": TEXT, "kind": "text", "purpose": "general"},
                     {"channel_id": NOTE, "kind": "text", "purpose": "general"},
                     {"channel_id": VOICE, "kind": "voice", "purpose": "voice_chat"}],
        "core_connection": {"host": "127.0.0.1", "port": 8443},
        "discord": {"guild_id": GUILD,
                    "application_id": "1583139543392194843",
                    "adult_role_id": ADULT,
                    "discord_token": "env:AI_RESIDENT_DISCORD_TOKEN"},
        "egress": {"mode": "discord"},
        "rest_polling": {"enabled": False},
        "consent_guide": {"channel_id": GUIDE},
        "notes": {"summary_channel_id": TEXT,
                  "long_note_channel_id": NOTE},
        "voice": {"response_channel_id": TEXT},
    }
    edge.update(overrides)
    return {"tenant_id": "verification-285", "edge": edge}


class FakeAdapter:
    def __init__(self, preflight_ok=True):
        self.health = GatewayHealth()
        self._preflight_ok = preflight_ok
        self.closed = False
        self.sent = []

    async def start(self, environ=None):
        self.health.record_ready(time.time())
        await asyncio.sleep(3600)

    async def close(self):
        self.closed = True

    def preflight(self):
        return {"ok": self._preflight_ok,
                "checks": {"consent_role_exists": self._preflight_ok,
                           "adult_role_exists": self._preflight_ok}}


class OfflineTest(unittest.TestCase):
    def test_ready_when_token_and_deps_present(self):
        result = offline_preflight(config(), ENV, has_discord=True,
                                   has_voice_recv=True)
        self.assertTrue(result["structural_ok"], result)
        self.assertTrue(result["ready_for_live"], result)
        self.assertTrue(result["discord_token_present"])
        self.assertNotIn("test-only-dummy", str(result))
        self.assertEqual(result["privileged_intents_required"],
                         ["members", "message_content"])
        self.assertTrue(result["checks"]["adult_role_snowflake"])
        self.assertTrue(result["adult_role_configured"])
        self.assertFalse(any("adult_role" in w
                             for w in result["warnings"]))

    def test_token_absent_not_ready_but_structural(self):
        env = {k: v for k, v in ENV.items()
               if k != "AI_RESIDENT_DISCORD_TOKEN"}
        result = offline_preflight(config(), env, has_discord=True,
                                   has_voice_recv=True)
        self.assertTrue(result["structural_ok"])
        self.assertFalse(result["ready_for_live"])

    def test_discord_py_absent_not_ready(self):
        result = offline_preflight(config(), ENV, has_discord=False,
                                   has_voice_recv=False)
        self.assertFalse(result["ready_for_live"])
        self.assertTrue(any("voice_recv" in w
                            for w in result["warnings"]))

    def test_rest_polling_enabled_blocks_gateway_round(self):
        result = offline_preflight(
            config(rest_polling={"enabled": True}), ENV,
            has_discord=True, has_voice_recv=True)
        self.assertFalse(result["checks"]["rest_polling_disabled"])
        self.assertFalse(result["structural_ok"])

    def test_guide_mixed_into_text_rejected(self):
        channels = [{"channel_id": TEXT, "kind": "text", "purpose": "general"},
                    {"channel_id": GUIDE, "kind": "text", "purpose": "general"},
                    {"channel_id": VOICE, "kind": "voice", "purpose": "voice_chat"}]
        result = offline_preflight(config(channels=channels), ENV,
                                   has_discord=True,
                                   has_voice_recv=True)
        self.assertFalse(
            result["checks"]["consent_guide_separate_from_text"])

    def test_placeholder_ids_rejected(self):
        result = offline_preflight(
            config(consent_role_id="000000000000000000"), ENV,
            has_discord=True, has_voice_recv=True)
        self.assertFalse(result["checks"]["consent_role_snowflake"]
                         and result["structural_ok"])

    def test_adult_role_missing_not_ready_fail_closed(self):
        cfg = config()
        del cfg["edge"]["discord"]["adult_role_id"]
        result = offline_preflight(cfg, ENV, has_discord=True,
                                   has_voice_recv=True)
        self.assertFalse(result["checks"]["adult_role_snowflake"])
        self.assertFalse(result["structural_ok"])
        self.assertFalse(result["ready_for_live"])
        self.assertFalse(result["adult_role_configured"])
        self.assertIn("edge.discord.adult_role_id",
                      result["missing_config"])
        self.assertTrue(any("adult_role_missing" in w
                            for w in result["warnings"]))

    def test_adult_role_invalid_not_ready(self):
        for bad in ("abc", "000000000000000000", "123"):
            cfg = config()
            cfg["edge"]["discord"]["adult_role_id"] = bad
            result = offline_preflight(cfg, ENV, has_discord=True,
                                       has_voice_recv=True)
            self.assertFalse(result["ready_for_live"], bad)
            self.assertFalse(
                result["checks"]["adult_role_snowflake"], bad)

    def test_adult_role_in_voice_section_accepted(self):
        # run_serviceと同じく edge.voice 優先・edge.discord 次点。
        cfg = config()
        del cfg["edge"]["discord"]["adult_role_id"]
        cfg["edge"]["voice"] = {"response_channel_id": TEXT,
                                "adult_role_id": ADULT}
        result = offline_preflight(cfg, ENV, has_discord=True,
                                   has_voice_recv=True)
        self.assertTrue(result["ready_for_live"], result)
        self.assertEqual(result["adult_role_id"], ADULT)
        # voice側が不正ならdiscord側が正しくてもvoice優先で不合格。
        cfg["edge"]["discord"]["adult_role_id"] = ADULT
        cfg["edge"]["voice"]["adult_role_id"] = "abc"
        result = offline_preflight(cfg, ENV, has_discord=True,
                                   has_voice_recv=True)
        self.assertFalse(result["ready_for_live"])


class OnlineTest(unittest.TestCase):
    def _run(self, adapter, session_exit=0):
        def checker(cfg, env):
            return BotSessionHealth(
                {"status": "healthy" if session_exit == 0 else "api_error",
                 "bot_id": "1583139543392194843"}, session_exit)
        return asyncio.run(online_preflight(
            config(), ENV, timeout_seconds=5.0,
            session_checker=checker,
            adapter_factory=lambda cfg: adapter,
            has_discord=True, has_voice_recv=True))

    def test_online_gateway_preflight_then_close_no_send(self):
        adapter = FakeAdapter(preflight_ok=True)
        result = self._run(adapter)
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["exit_code"], 0)
        self.assertTrue(result["online"]["gateway_connected"])
        self.assertTrue(
            result["online"]["preflight"]["checks"]
            ["consent_role_exists"])
        self.assertTrue(adapter.closed)
        self.assertEqual(adapter.sent, [])

    def test_online_preflight_ng_exit3(self):
        result = self._run(FakeAdapter(preflight_ok=False))
        self.assertFalse(result["ok"])
        self.assertEqual(result["exit_code"], 3)

    def test_session_failure_never_connects_gateway(self):
        adapter = FakeAdapter()
        result = self._run(adapter, session_exit=3)
        self.assertEqual(result["exit_code"], 3)
        self.assertFalse(adapter.closed)  # adapter未使用

    def test_token_absent_exit2_no_network(self):
        env = {k: v for k, v in ENV.items()
               if k != "AI_RESIDENT_DISCORD_TOKEN"}
        called = []
        result = asyncio.run(online_preflight(
            config(), env,
            session_checker=lambda c, e: called.append(1),
            has_discord=True, has_voice_recv=True))
        self.assertEqual(result["exit_code"], 2)
        self.assertEqual(called, [])


class FakeVoiceClient:
    def is_connected(self):
        return True


class FakeRoundTransport:
    def __init__(self, adapter):
        self._adapter = adapter

    async def send_message_async(self, request):
        self._adapter.sent.append(request)
        if self._adapter.echo:
            # Gatewayが自投稿をMESSAGE_CREATEで返す相当。
            self._adapter.on_event({
                "event_id": "900000000000000001",
                "channel_id": request.channel_id,
                "author_id": "1583139543392194843",
                "text": request.content, "is_bot": True})
        return DiscordSendResult(
            message_id="900000000000000001",
            channel_id=request.channel_id)


class FakeRoundAdapter(FakeAdapter):
    def __init__(self, on_event, *, preflight_ok=True, echo=True,
                 voice_ok=True, adult_ok=True):
        super().__init__(preflight_ok=preflight_ok)
        self.on_event = on_event
        self.echo = echo
        self.voice_ok = voice_ok
        self.adult_ok = adult_ok
        self.voice_joined = False
        self.voice_buffer = None

    def preflight(self):
        return {"ok": self._preflight_ok,
                "checks": {"consent_role_exists": self._preflight_ok,
                           "adult_role_exists": self.adult_ok,
                           "manage_roles": self._preflight_ok,
                           "send_messages": self._preflight_ok,
                           "vc_connect": self._preflight_ok},
                "missing_by_channel": {}, "voice_missing": []}

    def transport(self):
        return FakeRoundTransport(self)

    async def connect_voice(self):
        self.voice_joined = True
        if not self.voice_ok:
            raise RuntimeError("synthetic voice failure")
        return FakeVoiceClient()


class LiveRoundTest(unittest.TestCase):
    def _run(self, adapter_holder, env=None, **kwargs):
        def checker(cfg, environ):
            # application_idピン留めがlive configへ届いていること。
            self.assertEqual(cfg.application_id,
                             "1583139543392194843")
            self.assertEqual(cfg.consent_guide_channel_id, GUIDE)
            return BotSessionHealth(
                {"status": "healthy",
                 "bot_id": "1583139543392194843"}, 0)
        kwargs.setdefault("confirm_live_probe", True)
        kwargs.setdefault("timeout_seconds", 5.0)
        kwargs.setdefault("receive_timeout_seconds", 1.0)
        return asyncio.run(live_round(
            config(), ENV if env is None else env,
            session_checker=checker,
            adapter_factory=lambda cfg, sink: adapter_holder(sink),
            has_discord=True, has_voice_recv=True, **kwargs))

    def test_full_round_preflight_send_echo_role_voice(self):
        holder = {}
        def make(sink):
            holder["adapter"] = FakeRoundAdapter(sink)
            return holder["adapter"]
        result = self._run(make)
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["exit_code"], 0)
        stages = result["stages"]
        for stage in ("offline_preflight", "session", "gateway",
                      "preflight", "consent_role", "adult_role",
                      "text_send", "text_receive", "voice_connect"):
            self.assertTrue(stages[stage]["ok"], (stage, result))
        adapter = holder["adapter"]
        self.assertEqual(len(adapter.sent), 1)
        self.assertEqual(adapter.sent[0].channel_id, TEXT)
        self.assertEqual(adapter.sent[0].content, PROBE_TEXT)
        self.assertTrue(adapter.sent[0].nonce.startswith("live-round-"))
        self.assertTrue(adapter.voice_joined)
        self.assertTrue(adapter.closed)
        # トークン実値・プローブ本文は結果へ出さない。
        self.assertNotIn("test-only-dummy", str(result))
        self.assertNotIn(PROBE_TEXT, str(result))

    def test_without_confirm_no_network(self):
        called = []
        result = asyncio.run(live_round(
            config(), ENV, confirm_live_probe=False,
            session_checker=lambda c, e: called.append(1),
            has_discord=True, has_voice_recv=True))
        self.assertEqual(result["exit_code"], 2)
        self.assertEqual(called, [])

    def test_token_absent_exit2_no_session(self):
        env = {k: v for k, v in ENV.items()
               if k != "AI_RESIDENT_DISCORD_TOKEN"}
        called = []
        result = asyncio.run(live_round(
            config(), env, confirm_live_probe=True,
            session_checker=lambda c, e: called.append(1),
            has_discord=True, has_voice_recv=True))
        self.assertEqual(result["exit_code"], 2)
        self.assertEqual(called, [])

    def test_preflight_ng_stops_before_send_and_voice(self):
        holder = {}
        def make(sink):
            holder["adapter"] = FakeRoundAdapter(
                sink, preflight_ok=False)
            return holder["adapter"]
        result = self._run(make)
        self.assertEqual(result["exit_code"], 3)
        self.assertFalse(result["stages"]["consent_role"]["ok"])
        self.assertEqual(holder["adapter"].sent, [])
        self.assertFalse(holder["adapter"].voice_joined)
        self.assertTrue(holder["adapter"].closed)

    def test_adult_role_nonexistent_stops_before_send_and_voice(self):
        holder = {}
        def make(sink):
            holder["adapter"] = FakeRoundAdapter(
                sink, adult_ok=False)
            return holder["adapter"]
        result = self._run(make)
        self.assertEqual(result["exit_code"], 3)
        self.assertFalse(result["stages"]["adult_role"]["ok"])
        self.assertEqual(result["stages"]["adult_role"]["adult_role_id"],
                         ADULT)
        self.assertEqual(holder["adapter"].sent, [])
        self.assertFalse(holder["adapter"].voice_joined)
        self.assertTrue(holder["adapter"].closed)

    def test_echo_timeout_stops_before_voice(self):
        holder = {}
        def make(sink):
            holder["adapter"] = FakeRoundAdapter(sink, echo=False)
            return holder["adapter"]
        result = self._run(make, receive_timeout_seconds=0.2)
        self.assertEqual(result["exit_code"], 3)
        self.assertEqual(result["stages"]["text_receive"]["reason"],
                         "echo_timeout")
        self.assertFalse(holder["adapter"].voice_joined)

    def test_voice_failure_exit3_after_text_ok(self):
        holder = {}
        def make(sink):
            holder["adapter"] = FakeRoundAdapter(sink, voice_ok=False)
            return holder["adapter"]
        result = self._run(make)
        self.assertEqual(result["exit_code"], 3)
        self.assertTrue(result["stages"]["text_receive"]["ok"])
        self.assertFalse(result["stages"]["voice_connect"]["ok"])

    def test_probe_channel_outside_config_rejected(self):
        result = self._run(lambda sink: FakeRoundAdapter(sink),
                           text_channel_id=GUIDE)
        self.assertEqual(result["exit_code"], 2)
        self.assertFalse(result["stages"]["probe_channel"]["ok"])

    def test_skip_send_waits_operator_message_metadata_only(self):
        holder = {}
        def make(sink):
            adapter = FakeRoundAdapter(sink)
            holder["adapter"] = adapter
            orig_start = adapter.start
            async def start(environ=None):
                task = asyncio.ensure_future(orig_start(environ))
                await asyncio.sleep(0.05)
                sink({"event_id": "900000000000000002",
                      "channel_id": TEXT, "author_id": "111",
                      "text": "operator secret words",
                      "is_bot": False})
                await task
            adapter.start = start
            return adapter
        result = self._run(make, send_probe=False, join_voice=False)
        self.assertTrue(result["ok"], result)
        self.assertEqual(holder["adapter"].sent, [])
        self.assertNotIn("operator secret words", str(result))
        self.assertEqual(
            result["stages"]["text_receive"]["text_length"],
            len("operator secret words"))

    def test_verification_config_passes_application_and_guide(self):
        vconfig = VerificationConfig.from_config_dict(config(), ENV)
        live = vconfig.discord_live_config()
        self.assertEqual(live.application_id, "1583139543392194843")
        self.assertEqual(live.consent_guide_channel_id, GUIDE)


class PrivilegedIntentsRequired(Exception):
    """discord.py の同名例外（close code 4014）の合成相当。"""

    code = 4014


class PrerequisiteBlockersTest(unittest.TestCase):
    """レーンC第327波: 前提不足の機械検出とintent未確認の安全停止。"""

    def test_blockers_token_and_adult_role_and_intent_status(self):
        cfg = config()
        del cfg["edge"]["discord"]["adult_role_id"]
        env = {k: v for k, v in ENV.items()
               if k != "AI_RESIDENT_DISCORD_TOKEN"}
        result = offline_preflight(cfg, env, has_discord=True,
                                   has_voice_recv=True)
        self.assertFalse(result["ready_for_live"])
        self.assertIn("discord_token_missing", result["blockers"])
        self.assertIn("check_failed:adult_role_snowflake",
                      result["blockers"])
        self.assertEqual(result["privileged_intents_required"],
                         ["members", "message_content"])
        self.assertEqual(
            result["privileged_intents_status"],
            "unconfirmed_until_gateway_connect")
        self.assertTrue(any(
            w.startswith("privileged_intents_unconfirmed")
            for w in result["warnings"]))

    def test_ready_has_no_blockers_but_intent_still_unconfirmed(self):
        result = offline_preflight(config(), ENV, has_discord=True,
                                   has_voice_recv=True)
        self.assertTrue(result["ready_for_live"], result)
        self.assertEqual(result["blockers"], [])
        # 無接続ではPortal有効化を確認済みにしない。
        self.assertEqual(
            result["privileged_intents_status"],
            "unconfirmed_until_gateway_connect")

    def test_classify_gateway_error(self):
        self.assertEqual(
            classify_gateway_error(PrivilegedIntentsRequired()),
            "privileged_intents_not_enabled")
        coded = RuntimeError("synthetic")
        coded.code = 4014
        self.assertEqual(classify_gateway_error(coded),
                         "privileged_intents_not_enabled")
        self.assertEqual(classify_gateway_error(RuntimeError()),
                         "gateway_connect_failed")
        self.assertEqual(classify_gateway_error(None),
                         "gateway_connect_failed")

    def test_live_round_intent_rejection_stops_before_send_voice(self):
        holder = {}

        def make(sink):
            adapter = FakeRoundAdapter(sink)

            async def start(environ=None):
                raise PrivilegedIntentsRequired("synthetic 4014")

            adapter.start = start
            holder["adapter"] = adapter
            return adapter

        def checker(cfg, environ):
            return BotSessionHealth(
                {"status": "healthy",
                 "bot_id": "1583139543392194843"}, 0)

        result = asyncio.run(live_round(
            config(), ENV, confirm_live_probe=True,
            timeout_seconds=5.0, session_checker=checker,
            adapter_factory=lambda cfg, sink: make(sink),
            has_discord=True, has_voice_recv=True))
        self.assertEqual(result["exit_code"], 3)
        self.assertEqual(result["stages"]["gateway"]["reason"],
                         "privileged_intents_not_enabled")
        self.assertEqual(holder["adapter"].sent, [])
        self.assertFalse(holder["adapter"].voice_joined)
        self.assertTrue(holder["adapter"].closed)
        self.assertNotIn("test-only-dummy", str(result))

    def test_online_preflight_intent_rejection_classified(self):
        adapter = FakeAdapter()

        async def start(environ=None):
            raise PrivilegedIntentsRequired("synthetic 4014")

        adapter.start = start

        def checker(cfg, env):
            return BotSessionHealth(
                {"status": "healthy",
                 "bot_id": "1583139543392194843"}, 0)

        result = asyncio.run(online_preflight(
            config(), ENV, timeout_seconds=5.0,
            session_checker=checker,
            adapter_factory=lambda cfg: adapter,
            has_discord=True, has_voice_recv=True))
        self.assertEqual(result["exit_code"], 3)
        self.assertEqual(result["online"]["gateway_error"],
                         "privileged_intents_not_enabled")
        self.assertFalse(result["online"]["gateway_connected"])


if __name__ == "__main__":
    unittest.main()
