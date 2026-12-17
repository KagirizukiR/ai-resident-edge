"""live_preflight単体テスト。実Discord接続・実トークンは使わない。"""
import asyncio
import time
import unittest

from edge.discord_live import BotSessionHealth, GatewayHealth
from integration.live_preflight import offline_preflight, online_preflight

GUILD = "1583234424588206122"
TEXT = "1583235196298465300"
NOTE = "1583235478528987157"
GUIDE = "1583235867827241011"
VOICE = "1583236085956214885"
ROLE = "1583236527498993815"
ENV = {"AI_RESIDENT_DISCORD_TOKEN": "test-only-dummy",
       "AI_RESIDENT_TENANT_TOKEN": "test-only-tenant",
       "AI_RESIDENT_VERIFY_PUBLIC_KEY": "ab" * 32}


def config(**overrides):
    edge = {
        "db_path": "data/edge.db",
        "consent_role_id": ROLE,
        "tenant_token": "env:AI_RESIDENT_TENANT_TOKEN",
        "verify_public_key": "env:AI_RESIDENT_VERIFY_PUBLIC_KEY",
        "channels": [{"channel_id": TEXT, "kind": "text"},
                     {"channel_id": NOTE, "kind": "text"},
                     {"channel_id": VOICE, "kind": "voice"}],
        "core_connection": {"host": "127.0.0.1", "port": 8443},
        "discord": {"guild_id": GUILD,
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
                "checks": {"consent_role_exists": self._preflight_ok}}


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
        # adult role未設定は警告（VC同意者経路はfail-closed）。
        self.assertTrue(any("adult_role_missing" in w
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
        channels = [{"channel_id": TEXT, "kind": "text"},
                    {"channel_id": GUIDE, "kind": "text"},
                    {"channel_id": VOICE, "kind": "voice"}]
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


if __name__ == "__main__":
    unittest.main()
