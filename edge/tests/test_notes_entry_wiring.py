"""notes定期生成の入口配線とactivity_store注入の回帰テスト。

入口（tools.run_service）が PeriodicGenerator を常駐タスクとして
組み立て、adapterと同じ ActivityStateStore を注入することで、
periodic scope の計上（計上マーク・投稿時刻永続化）が再起動後も
頻度上限・種別上限に効くことを固定する。あわせて kill switch・
連続制限・頻度上限・チャンネル許可・同意判定の既存ガードが
定期生成にも効くことを確認する。外部送信は行わない
（モックegress＋署名付き偽Core）。
"""
import hashlib
import json
import sqlite3
import tempfile
import time
import unittest
from dataclasses import replace
from pathlib import Path

from edge.activity_state import ActivityStateStore
from edge.egress import Egress
from edge.guard import Guard
from edge.memory import MemoryStore
from integration.notes import PeriodicGenerator
from shared.signing import derive_public_key, encode_key, sign_payload
from shared.wire import Action, GenerationKind, WireInstruction
from tools.run_service import build_edge_service, check_service

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_700_000_000.0
TENANT = "tenant-notes-entry"

ENV = {"AI_RESIDENT_TENANT_TOKEN": "test-tenant-token-value",
       "AI_RESIDENT_VERIFY_PUBLIC_KEY": encode_key(PUBLIC_KEY)}


class FakeCore:
    """署名付きspeak指示だけを返すCore役。呼び出しを数える。"""

    def __init__(self):
        self.calls = []

    def handle_decide(self, *, request_id, destination, now=None,
                      delivery_action="post", kind=None, **_kwargs):
        self.calls.append((request_id, kind))
        unsigned = WireInstruction(
            tenant_id=TENANT, request_id=request_id,
            action=Action.SPEAK, destination=destination,
            text="定期生成の本文です",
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
        "consent_role_id": "000000000000000001",
        "tenant_token": "env:AI_RESIDENT_TENANT_TOKEN",
        "verify_public_key": "env:AI_RESIDENT_VERIFY_PUBLIC_KEY",
        "channels": [{"channel_id": "c1", "kind": "text", "purpose": "general"}],
        "core_connection": {"host": "127.0.0.1", "port": 9},
        "discord": {"guild_id": "g1",
                    "discord_token": "env:AI_RESIDENT_DISCORD_TOKEN"},
        "egress": {"mode": "mock"},
        "guard": {"max_posts_per_hour": 2, "max_consecutive": 2},
        "notes": {"interval_seconds": 3600,
                  "retry_cooldown_seconds": 60},
        "worker": {"pending_interval_seconds": 0.5,
                   "heartbeat_interval_seconds": 0.5,
                   "tick_seconds": 0.1},
        "voice": {"enabled": False},
        "status": {"enabled": False},
    }
    edge.update(edge_over)
    return {"tenant_id": TENANT, "edge": edge}


def seed_memory(workdir: str, at: float) -> None:
    memory = MemoryStore(f"{workdir}/edge.db")
    memory.record("c1", "u1", "今日の話題です", at - 60)
    memory.close()


def query(workdir: str, sql: str):
    conn = sqlite3.connect(f"file:{workdir}/edge.db?mode=ro", uri=True)
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


class TestNotesSettings(unittest.TestCase):
    def test_default_enabled_first_text_channel(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_config(tmp)
            del config["edge"]["notes"]
            status = check_service("edge", config, environ=ENV)
            self.assertTrue(status["notes_enabled"])
            self.assertEqual(status["notes_channels"],
                             {"summary": "c1", "long_note": "c1"})
            self.assertEqual(status["notes_interval_seconds"], 3600.0)

    def test_channel_outside_text_channels_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            config = make_config(
                tmp, notes={"summary_channel_id": "elsewhere"})
            with self.assertRaises(Exception):
                check_service("edge", config, environ=ENV)
            with self.assertRaises(Exception):
                build_edge_service(config, environ=ENV,
                                   log=lambda _e: None,
                                   core_client=FakeCore())

    def test_disabled_by_config(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            service = build_edge_service(
                make_config(tmp, notes={"enabled": False}),
                environ=ENV, log=logs.append, core_client=FakeCore())
            self.assertFalse(service.notes_enabled)
            self.assertIsNone(service.periodic_generator)
            self.assertNotIn("notes", service.worker.stats())
            service.start()
            try:
                disabled = [e for e in logs
                            if e["event"] == "edge.notes.disabled"]
                self.assertEqual(len(disabled), 1)
                self.assertEqual(disabled[0]["reason"],
                                 "config_disabled")
            finally:
                service.stop()


class TestNotesEntryDelivery(unittest.TestCase):
    def test_periodic_delivery_counted_and_limits_survive_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            seed_memory(tmp, NOW)
            logs = []
            core = FakeCore()
            service = build_edge_service(
                make_config(tmp), environ=ENV, log=logs.append,
                core_client=core)
            self.assertIsNotNone(service.periodic_generator)
            self.assertIn("notes", service.worker.stats())
            # activity_storeはadapterと同じ正本が注入されている。
            self.assertIs(
                service.periodic_generator._activity_store,
                service.activity_state)
            result = service._notes_tick(NOW)
            self.assertEqual(
                [(r["kind"], r["status"]) for r in result["results"]],
                [("long_note", "delivered"),
                 ("summary", "delivered")])
            self.assertEqual(service.status()["mock_sent"], 2)
            # periodic scopeで計上され、pendingマークは残らない。
            marks = query(
                tmp, "SELECT scope, counted FROM"
                     " edge_delivery_count_marks ORDER BY scope")
            self.assertEqual(marks, [("periodic", 1),
                                     ("periodic", 1)])
            self.assertEqual(
                query(tmp, "SELECT COUNT(*) FROM edge_post_times"),
                [(2,)])
            # ackは通常経路と同じack outboxへ預けられている。
            # 配送ack2件＋影武者判断報告2件（第266波）。
            self.assertEqual(service.ack_outbox.pending_count(), 4)
            service.stop()

            # 再起動: 種別上限（ノート1日1回・要約週2回最小間隔）
            # とguard頻度上限（2件/時、投稿時刻復元）の両方が効き、
            # 追加の定期生成・通常投稿は行われない。
            logs2 = []
            core2 = FakeCore()
            service2 = build_edge_service(
                make_config(tmp), environ=ENV, log=logs2.append,
                core_client=core2)
            try:
                restored = [e for e in logs2
                            if e["event"] ==
                            "edge.activity_state.restored"]
                self.assertEqual(
                    restored[0]["channels"]["c1"]["post_time_count"], 2)
                result2 = service2._notes_tick(NOW + 120)
                self.assertEqual(
                    [(r["kind"], r["status"], r["reason"])
                     for r in result2["results"]],
                    [("long_note", "skipped_frequency",
                      "frequency_limit"),
                     ("summary", "skipped_frequency",
                      "frequency_limit")])
                self.assertEqual(core2.calls, [])
                self.assertEqual(service2.status()["mock_sent"], 0)
                # guard側も復元した投稿時刻で頻度上限が効く。
                verdict = service2.guard.precheck(
                    _probe_candidate(NOW + 120), NOW + 120)
                self.assertEqual(verdict.reason, "frequency_limit")
                notes = service2.notes_status(NOW + 120)
                self.assertEqual(
                    notes["kinds"]["long_note"]
                    ["delivered_in_window"], 1)
                self.assertEqual(
                    notes["kinds"]["summary"]["due_reason"],
                    "frequency_limit")
            finally:
                service2.stop()

    def test_periodic_crash_after_delivery_reconciled_once_on_restart(self):
        """配送直後落下（計上・試行記録前）を入口再起動で1回だけ補正。

        outboxはdeliveredのまま、summary分の計上マークをpendingへ
        戻し投稿時刻とperiodic_generation記録を消して落下を模擬する。
        再起動（build_edge_service）でadapter照合がperiodic scopeを
        投稿時刻へ1回だけ戻し、guard頻度上限（2件/時）が効いて
        再生成・再配送は起きない。もう一度再起動しても二重計上
        しない。
        """
        with tempfile.TemporaryDirectory() as tmp:
            seed_memory(tmp, NOW)
            service = build_edge_service(
                make_config(tmp), environ=ENV, log=lambda _e: None,
                core_client=FakeCore())
            result = service._notes_tick(NOW)
            self.assertEqual(
                [r["status"] for r in result["results"]],
                ["delivered", "delivered"])
            self.assertEqual(service.status()["mock_sent"], 2)
            service.stop()

            conn = sqlite3.connect(f"{tmp}/edge.db")
            key = conn.execute(
                "SELECT idempotency_key FROM edge_delivery_count_marks"
                " WHERE scope = 'periodic'"
                " AND idempotency_key LIKE 'periodic:summary:%'"
            ).fetchone()[0]
            conn.execute(
                "UPDATE edge_delivery_count_marks SET counted = 0,"
                " counted_at = 0 WHERE idempotency_key = ?", (key,))
            conn.execute(
                "DELETE FROM edge_post_times WHERE delivery_key = ?",
                (key,))
            conn.execute(
                "DELETE FROM periodic_generation WHERE request_id = ?",
                (key,))
            conn.commit(); conn.close()
            self.assertEqual(
                query(tmp, "SELECT COUNT(*) FROM edge_post_times"),
                [(1,)])

            logs2 = []
            core2 = FakeCore()
            service2 = build_edge_service(
                make_config(tmp), environ=ENV, log=logs2.append,
                core_client=core2)
            try:
                reconciled = [
                    e for e in logs2
                    if e["event"] == "edge.activity_state.reconciled"]
                self.assertEqual(len(reconciled), 1, logs2)
                self.assertEqual(reconciled[0]["scope"], "periodic")
                self.assertEqual(reconciled[0]["outcome"], "applied")
                self.assertEqual(
                    query(tmp, "SELECT COUNT(*) FROM edge_post_times"),
                    [(2,)])
                self.assertEqual(
                    query(tmp, "SELECT COUNT(*) FROM"
                               " edge_delivery_count_marks"
                               " WHERE counted = 0"),
                    [(0,)])
                # 戻した投稿時刻でguard頻度上限が効き、記録が消えた
                # summaryも再生成・再配送されない。
                result2 = service2._notes_tick(NOW + 120)
                by_kind = {r["kind"]: (r["status"], r["reason"])
                           for r in result2["results"]}
                self.assertEqual(by_kind["summary"],
                                 ("skipped_guard", "frequency_limit"))
                self.assertEqual(by_kind["long_note"][0],
                                 "skipped_frequency")
                self.assertEqual(core2.calls, [])
                self.assertEqual(service2.status()["mock_sent"], 0)
            finally:
                service2.stop()

            # 再々起動でも二重計上しない（照合ログなし・件数不変）。
            logs3 = []
            service3 = build_edge_service(
                make_config(tmp), environ=ENV, log=logs3.append,
                core_client=FakeCore())
            try:
                self.assertEqual(
                    [e for e in logs3
                     if e["event"]
                     == "edge.activity_state.reconciled"], [])
                self.assertEqual(
                    query(tmp, "SELECT COUNT(*) FROM edge_post_times"),
                    [(2,)])
                self.assertEqual(
                    query(tmp, "SELECT scope, counted FROM"
                               " edge_delivery_count_marks"
                               " ORDER BY scope"),
                    [("periodic", 1), ("periodic", 1)])
            finally:
                service3.stop()

    def test_kill_switch_file_stops_periodic_generation(self):
        with tempfile.TemporaryDirectory() as tmp:
            seed_memory(tmp, NOW)
            core = FakeCore()
            service = build_edge_service(
                make_config(tmp), environ=ENV, log=lambda _e: None,
                core_client=core)
            try:
                Path(service.kill_switch_file).write_text(
                    "stop", encoding="utf-8")
                result = service._notes_tick(NOW)
                self.assertEqual(
                    [(r["status"], r["reason"])
                     for r in result["results"]],
                    [("skipped_guard", "kill_switch")] * 2)
                # 生成前に止まるため生成上限を消費しない。
                self.assertEqual(core.calls, [])
                self.assertEqual(service.status()["mock_sent"], 0)
                self.assertEqual(
                    query(tmp, "SELECT COUNT(*) FROM edge_post_times"),
                    [(0,)])
                self.assertEqual(
                    query(tmp, "SELECT COUNT(*) FROM"
                               " edge_delivery_count_marks"
                               " WHERE counted = 0"),
                    [(0,)])
                # decide未成立のためnackも滞留も作らない。
                self.assertEqual(service.ack_outbox.pending_count(), 0)
                # kill switchを消せば次周期で再開する。
                Path(service.kill_switch_file).unlink()
                result2 = service._notes_tick(NOW + 120)
                self.assertEqual(
                    [r["status"] for r in result2["results"]],
                    ["delivered", "delivered"])
                self.assertEqual(service.status()["mock_sent"], 2)
            finally:
                service.stop()

    def test_worker_task_runs_notes_tick(self):
        with tempfile.TemporaryDirectory() as tmp:
            seed_memory(tmp, time.time())
            logs = []
            service = build_edge_service(
                make_config(tmp, notes={"interval_seconds": 0.5,
                                        "retry_cooldown_seconds": 60}),
                environ=ENV, log=logs.append, core_client=FakeCore())
            service.start()
            try:
                deadline = time.time() + 5.0
                while time.time() < deadline:
                    if any(e["event"] == "edge.notes.tick"
                           for e in logs):
                        break
                    time.sleep(0.05)
                ticks = [e for e in logs
                         if e["event"] == "edge.notes.tick"]
                self.assertTrue(ticks, logs)
                self.assertIn("edge.notes.enabled",
                              [e["event"] for e in logs])
                self.assertEqual(service.status()["mock_sent"], 2)
            finally:
                service.stop()
            dumped = json.dumps(logs)
            self.assertNotIn("test-tenant-token-value", dumped)
            self.assertNotIn("今日の話題です", dumped)


def _probe_candidate(now):
    from edge.contracts import Candidate
    return Candidate(event_id="probe", channel_id="c1",
                     author_id="u1", kind="message", text="",
                     created_at=now)


class TestNotesGuards(unittest.TestCase):
    """定期生成単体でも既存ガード（同意・連続・チャンネル）が効く。"""

    def _generator(self, tmp, guard, **over):
        db = f"{tmp}/edge.db"
        memory = MemoryStore(db)
        memory.record("c1", "u1", "今日の話題です", NOW - 60)
        store = ActivityStateStore(db)
        guard.set_post_time_sinks(store.append_post_time,
                                  store.prune_post_times)
        acks = []
        parts = dict(
            memory=memory, guard=guard,
            egress=Egress(PUBLIC_KEY, db_path=db), core=FakeCore(),
            verify_public_key=PUBLIC_KEY, tenant_id=TENANT,
            token="test-tenant-token-value",
            channels={GenerationKind.SUMMARY: "c1"},
            ack_sink=lambda *args: acks.append(args),
            activity_store=store, db_path=db)
        parts.update(over)
        return PeriodicGenerator(**parts), acks

    def test_consent_checker_false_skips_before_generation(self):
        with tempfile.TemporaryDirectory() as tmp:
            guard = Guard({"c1"}, max_posts_per_hour=30,
                          max_consecutive=2)
            generator, acks = self._generator(
                tmp, guard,
                consent_checker=lambda _ch, _now: False)
            result = generator.generate_once(
                GenerationKind.SUMMARY, "c1", NOW)
            self.assertEqual((result.status, result.reason),
                             ("skipped_guard", "consent_missing"))
            self.assertEqual(acks, [])
            self.assertEqual(
                query(tmp, "SELECT COUNT(*) FROM edge_post_times"),
                [(0,)])

    def test_consecutive_limit_blocks_periodic(self):
        with tempfile.TemporaryDirectory() as tmp:
            guard = Guard({"c1"}, max_posts_per_hour=30,
                          max_consecutive=2)
            guard.note_posted("c1", NOW - 10)
            guard.note_posted("c1", NOW - 5)
            generator, acks = self._generator(tmp, guard)
            result = generator.generate_once(
                GenerationKind.SUMMARY, "c1", NOW)
            self.assertEqual((result.status, result.reason),
                             ("skipped_guard", "consecutive_limit"))
            self.assertEqual(acks, [])

    def test_channel_not_allowed_blocks_periodic(self):
        with tempfile.TemporaryDirectory() as tmp:
            guard = Guard({"other"}, max_posts_per_hour=30,
                          max_consecutive=2)
            generator, acks = self._generator(tmp, guard)
            result = generator.generate_once(
                GenerationKind.SUMMARY, "c1", NOW)
            self.assertEqual((result.status, result.reason),
                             ("skipped_guard", "channel_not_allowed"))
            self.assertEqual(acks, [])


if __name__ == "__main__":
    unittest.main()
