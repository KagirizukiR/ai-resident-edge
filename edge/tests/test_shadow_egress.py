"""影武者（egress.mode=shadow）の構造担保テスト（レーンC第243波）。

Gateway受信・生成・判断記録は回るが、Discordへの投稿・DM・
ロール付与/剥奪・VC接続は入口（実transport非注入）と接続境界
（DiscordLiveAdapter.shadow_mode）の二重で構造的に止まる。
トークン未設定・guild未設定では黙ってモックへ倒さず拒否する。
実Discord接続・外部送信は行わない（偽Core＋合成イベント）。
"""
import asyncio
import io
import sqlite3
import hashlib
import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from edge.discord_adapter import DiscordSendRequest
from edge.discord_live import (DiscordLiveAdapter, DiscordLiveConfig,
                               ShadowSinkPersistenceError,
                               ShadowSinkTransport, check_bot_session,
                               validate_shadow_sink_persistence)
from shared.signing import derive_public_key, encode_key, sign_payload
from shared.wire import Action, WireInstruction
from tools.run_service import build_edge_service, check_service

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_700_000_000.0
TENANT = "tenant-shadow-entry"
GUILD = "1583234424588206122"
APP = "1583139543392194843"
ROLE = "1583236527498993815"
CHANNEL = "111111111111111111"

ENV = {"AI_RESIDENT_TENANT_TOKEN": "test-tenant-token-value",
       "AI_RESIDENT_VERIFY_PUBLIC_KEY": encode_key(PUBLIC_KEY),
       "AI_RESIDENT_DISCORD_TOKEN": "test-discord-token-value"}


class FakeCore:
    def __init__(self):
        self.calls = []

    def handle_decide(self, *, request_id, destination, now=None,
                      delivery_action="post", kind=None, **_kwargs):
        self.calls.append((request_id, kind))
        unsigned = WireInstruction(
            tenant_id=TENANT, request_id=request_id,
            action=Action.SPEAK, destination=destination,
            text="影武者の生成本文です",
            expires_at=(NOW if now is None else now) + 600,
            signature="", model="haiku", estimated_yen=0.001,
            instruction_id=request_id, idempotency_key=request_id,
            delivery_action=delivery_action)
        return replace(unsigned, signature=sign_payload(
            unsigned.payload(), PRIVATE_KEY))

    def health(self):
        return {"ok": True}

    def send_heartbeat(self, payload):
        return {"ok": True}

    def handle_ack(self, **_kwargs):
        return {"ok": True}


def make_config(workdir: str, **edge_over) -> dict:
    edge = {
        "db_path": f"{workdir}/edge.db",
        "consent_role_id": ROLE,
        "self_author_id": "999999999999999999",
        "tenant_token": "env:AI_RESIDENT_TENANT_TOKEN",
        "verify_public_key": "env:AI_RESIDENT_VERIFY_PUBLIC_KEY",
        "channels": [{"channel_id": CHANNEL, "kind": "text", "purpose": "general"}],
        "core_connection": {"host": "127.0.0.1", "port": 9},
        "discord": {"guild_id": GUILD, "application_id": APP,
                    "discord_token": "env:AI_RESIDENT_DISCORD_TOKEN"},
        "egress": {"mode": "shadow"},
        "notes": {"enabled": False},
        "voice": {"enabled": True},
        "status": {"enabled": False},
    }
    edge.update(edge_over)
    return {"tenant_id": TENANT, "edge": edge}


class TestShadowSettings(unittest.TestCase):
    def test_check_pins_verification_ids_and_disables_voice(self):
        with tempfile.TemporaryDirectory() as tmp:
            status = check_service("edge", make_config(tmp), environ=ENV)
            self.assertEqual(status["egress_mode"], "shadow")
            self.assertTrue(status["egress_shadow"])
            self.assertEqual(status["discord_guild_id"], GUILD)
            self.assertEqual(status["discord_application_id"], APP)
            self.assertEqual(status["voice_consent_role_id"], ROLE)
            self.assertFalse(status["voice_enabled"])
            self.assertEqual(status["voice_disabled_reason"],
                             "egress_mode_shadow")
            self.assertTrue(status["shadow_sink_enabled"])
            self.assertTrue(status["shadow_sink_persistent"])
            self.assertTrue(status["shadow_sink_snapshot_path"].endswith(
                "shadow-sink-snapshot.json"))
            self.assertEqual(status["shadow_sink_records_total"], 0)
            self.assertNotIn("test-discord-token-value",
                             json.dumps(status))

    def test_shadow_without_token_or_guild_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = {k: v for k, v in ENV.items()
                   if k != "AI_RESIDENT_DISCORD_TOKEN"}
            with self.assertRaises(Exception):
                check_service("edge", make_config(tmp), environ=env)
            config = make_config(
                tmp, discord={"discord_token":
                              "env:AI_RESIDENT_DISCORD_TOKEN"})
            with self.assertRaises(Exception):
                check_service("edge", config, environ=ENV)


class TestShadowBoundary(unittest.TestCase):
    def _adapter(self):
        return DiscordLiveAdapter(
            config=DiscordLiveConfig(
                guild_id=GUILD, application_id=APP, shadow_mode=True),
            on_event=lambda event: None)

    def test_transport_and_role_and_voice_cannot_write(self):
        adapter = self._adapter()
        transport = adapter.transport()
        self.assertIsInstance(transport, ShadowSinkTransport)
        result = transport.send_message(DiscordSendRequest(
            channel_id=CHANNEL, content="本文は保持されない"))
        self.assertEqual(result.message_id, "shadow-1")
        self.assertEqual(transport.records[0]["text_chars"],
                         len("本文は保持されない"))
        self.assertNotIn("content", transport.records[0])
        role = adapter.role_request(
            {"action": "grant_role", "user_id": "u1", "role_id": ROLE})
        self.assertEqual(role["status"], "shadow_recorded")
        self.assertEqual(adapter.shadow_role_requests, 1)
        with self.assertRaises(RuntimeError):
            asyncio.run(adapter.connect_voice())

    def test_other_guild_events_are_dropped(self):
        adapter = self._adapter()
        self.assertTrue(adapter._other_guild({"guild_id": "other"}))
        self.assertFalse(adapter._other_guild({"guild_id": GUILD}))
        self.assertFalse(adapter._other_guild({"guild_id": ""}))

    def test_application_pin_mismatch_is_rejected(self):
        def opener(request, timeout=None):
            return io.BytesIO(json.dumps(
                {"id": "000000000000000001",
                 "username": "other-bot"}).encode())

        health = check_bot_session(
            DiscordLiveConfig(application_id=APP), ENV,
            opener=opener)
        self.assertEqual(health.payload["status"],
                         "application_mismatch")
        self.assertEqual(health.exit_code, 3)


class TestShadowRound(unittest.TestCase):
    def test_generation_records_to_sink_and_ledger_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            core = FakeCore()
            service = build_edge_service(
                make_config(tmp), environ=ENV, log=lambda e: None,
                core_client=core)
            try:
                self.assertEqual(service.egress_mode, "shadow")
                self.assertIsNotNone(service._live_adapter)
                self.assertTrue(
                    service._live_adapter.config.shadow_mode)
                # 入口は実transportでなく永続化sinkを注入している。
                self.assertIsNone(service._mock_sink)
                self.assertIsNotNone(service._shadow_sink)
                self.assertIsNotNone(service._mock_role_egress)
                event = {
                    "event_id": "e-shadow-1", "guild_id": GUILD,
                    "channel_id": CHANNEL, "author_id": "u1",
                    "text": "こんにちは", "created_at": NOW,
                    "is_bot": False, "mentions_self": True,
                }
                result = service.adapter.process_event(event, NOW)
                service._on_result(event, NOW, result)
                self.assertEqual(result.status, "delivered")
                self.assertEqual(len(core.calls), 1)
                sink = service._shadow_sink.records
                self.assertEqual(len(sink), 1)
                self.assertEqual(sink[0]["channel_id"], CHANNEL)
                self.assertGreater(sink[0]["recorded_at"], 0)
                self.assertNotIn("影武者の生成本文です",
                                 json.dumps(sink, ensure_ascii=False))
                snapshot = json.loads(Path(
                    service.shadow_sink_snapshot_path).read_text(
                        encoding="utf-8"))
                self.assertEqual(snapshot["schema"],
                                 "shadow-sink-snapshot/1")
                self.assertEqual(snapshot["records_total"], 1)
                self.assertGreater(snapshot["captured_at"], 0)
                ledger = [json.loads(line) for line in Path(
                    service.decision_ledger_path).read_text(
                        encoding="utf-8").splitlines() if line.strip()]
                self.assertEqual(len(ledger), 1)
                self.assertEqual(ledger[0]["decision"], "delivered")
                status = service.status()
                self.assertTrue(status["egress_shadow"])
                self.assertEqual(status["discord_guild_id"], GUILD)
                self.assertEqual(status["mock_sent"], 1)
                self.assertTrue(status["shadow_sink"]["persistent"])
                self.assertEqual(
                    status["shadow_sink"]["records_total"], 1)
                self.assertEqual(
                    status["shadow_sink"]["snapshot_error"], "")
            finally:
                service.stop()


class TestShadowSinkPersistence(unittest.TestCase):
    """sink永続化（レーンC第253波）: 再起動単調・破損fail-closed。"""

    def _paths(self, tmp):
        return f"{tmp}/edge.db", f"{tmp}/shadow-sink-snapshot.json"

    def _send(self, sink, text="生成本文"):
        return sink.send_message(DiscordSendRequest(
            channel_id=CHANNEL, content=text))

    def test_restart_restores_records_and_total_is_monotonic(self):
        with tempfile.TemporaryDirectory() as tmp:
            db, snap = self._paths(tmp)
            ticks = iter([NOW, NOW + 1, NOW + 2, NOW + 3, NOW + 4])
            sink = ShadowSinkTransport(
                db_path=db, snapshot_path=snap,
                clock=lambda: next(ticks))
            # 起動時snapshot（baseline）が送信前に読める。
            self.assertEqual(json.loads(Path(snap).read_text(
                encoding="utf-8"))["records_total"], 0)
            self.assertEqual(self._send(sink).message_id, "shadow-1")
            self.assertEqual(self._send(sink).message_id, "shadow-2")
            sink.close()
            # close後は揮発記録へ倒れず拒否する。
            with self.assertRaises(Exception):
                self._send(sink)
            # プロセス再生成相当: 新transportが復元し総数は減らない。
            sink2 = ShadowSinkTransport(
                db_path=db, snapshot_path=snap, clock=lambda: NOW + 10)
            try:
                self.assertEqual(len(sink2.records), 2)
                self.assertEqual(sink2.records[0]["recorded_at"], NOW + 1)
                self.assertEqual(self._send(sink2).message_id, "shadow-3")
                snapshot = json.loads(Path(snap).read_text(
                    encoding="utf-8"))
                self.assertEqual(snapshot["records_total"], 3)
                self.assertEqual(snapshot["captured_at"], NOW + 10)
                self.assertEqual(sink2.status()["records_total"], 3)
            finally:
                sink2.close()

    def test_snapshot_behind_db_catches_up_on_restart(self):
        # DB commit後・snapshot書出し前に落ちた形。単調に追いつく。
        with tempfile.TemporaryDirectory() as tmp:
            db, snap = self._paths(tmp)
            sink = ShadowSinkTransport(db_path=db, snapshot_path=snap)
            self._send(sink)
            sink.close()
            Path(snap).write_text(json.dumps({
                "schema": "shadow-sink-snapshot/1", "records_total": 0,
                "captured_at": NOW}), encoding="utf-8")
            sink2 = ShadowSinkTransport(db_path=db, snapshot_path=snap)
            try:
                self.assertEqual(json.loads(Path(snap).read_text(
                    encoding="utf-8"))["records_total"], 1)
            finally:
                sink2.close()

    def test_corrupt_snapshot_is_refused_and_not_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            db, snap = self._paths(tmp)
            sink = ShadowSinkTransport(db_path=db, snapshot_path=snap)
            self._send(sink)
            sink.close()
            Path(snap).write_text("{broken", encoding="utf-8")
            with self.assertRaises(ShadowSinkPersistenceError) as ctx:
                ShadowSinkTransport(db_path=db, snapshot_path=snap)
            self.assertEqual(ctx.exception.reason_code,
                             "shadow_sink_snapshot_corrupt")
            self.assertEqual(Path(snap).read_text(encoding="utf-8"),
                             "{broken")
            with self.assertRaises(ShadowSinkPersistenceError):
                validate_shadow_sink_persistence(db, snap)
            with self.assertRaises(Exception):
                check_service("edge", make_config(tmp), environ=ENV)

    def test_snapshot_ahead_of_db_rollback_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            db, snap = self._paths(tmp)
            sink = ShadowSinkTransport(db_path=db, snapshot_path=snap)
            self._send(sink)
            sink.close()
            Path(snap).write_text(json.dumps({
                "schema": "shadow-sink-snapshot/1", "records_total": 5,
                "captured_at": NOW}), encoding="utf-8")
            with self.assertRaises(ShadowSinkPersistenceError) as ctx:
                ShadowSinkTransport(db_path=db, snapshot_path=snap)
            self.assertEqual(ctx.exception.reason_code,
                             "shadow_sink_total_rollback")

    def test_invalid_db_row_is_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            db, snap = self._paths(tmp)
            sink = ShadowSinkTransport(db_path=db, snapshot_path=snap)
            self._send(sink)
            sink.close()
            conn = sqlite3.connect(db)
            conn.execute("UPDATE shadow_sink_records"
                         " SET text_sha256='not-a-hash'")
            conn.commit()
            conn.close()
            with self.assertRaises(ShadowSinkPersistenceError) as ctx:
                ShadowSinkTransport(db_path=db, snapshot_path=snap)
            self.assertEqual(ctx.exception.reason_code,
                             "shadow_sink_record_invalid")

    def test_service_restart_keeps_sink_total(self):
        with tempfile.TemporaryDirectory() as tmp:
            core = FakeCore()
            service = build_edge_service(
                make_config(tmp), environ=ENV, log=lambda e: None,
                core_client=core)
            event = {
                "event_id": "e-shadow-1", "guild_id": GUILD,
                "channel_id": CHANNEL, "author_id": "u1",
                "text": "こんにちは", "created_at": NOW,
                "is_bot": False, "mentions_self": True,
            }
            result = service.adapter.process_event(event, NOW)
            service._on_result(event, NOW, result)
            self.assertEqual(result.status, "delivered")
            service.stop()
            # Edge再起動（サービス作り直し）でも総数は減らない。
            service2 = build_edge_service(
                make_config(tmp), environ=ENV, log=lambda e: None,
                core_client=FakeCore())
            try:
                status = service2.status()
                self.assertEqual(
                    status["shadow_sink"]["records_total"], 1)
                self.assertEqual(status["mock_sent"], 1)
                snapshot = json.loads(Path(
                    service2.shadow_sink_snapshot_path).read_text(
                        encoding="utf-8"))
                self.assertEqual(snapshot["records_total"], 1)
                # heartbeat周期でもsnapshotが再書出しされる。
                service2._heartbeat_tick(NOW + 60)
                snapshot = json.loads(Path(
                    service2.shadow_sink_snapshot_path).read_text(
                        encoding="utf-8"))
                self.assertEqual(snapshot["captured_at"], NOW + 60)
                self.assertEqual(snapshot["records_total"], 1)
            finally:
                service2.stop()


if __name__ == "__main__":
    unittest.main()
