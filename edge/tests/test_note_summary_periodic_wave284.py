"""ノート・要約定期生成の合成1周（レーンC第284波）。

ノート検証チャンネル 1583235478528987157 を想定し、既存経路
integration.notes.PeriodicGenerator（頻度判定→guard事前判定→
Edge記憶からの文脈抽出・文脈予算整形→生成mock（Core役）→
署名検証・guard再検証→単一egress→MockDiscordTransport→記憶記録）
を時間進行つきで閉じる。

実測対象: 日次ノート1日1回 / 週次要約週2回（最小間隔3.5日・
rolling窓）/ 文脈階層（ノートは当日中心・要約は直近7日）と
文字数予算の切り詰め（固定事実は落とさない）/ 固定事実予算超過の
ゲートウェイ拒否と通知・クールダウン / guard再検証（生成中の
kill switch・同意撤回）/ 署名不正 / 素材なし・沈黙は上限を
消費しない / egress配送と記憶記録・再起動後の頻度上限。
実Discord接続・トークン・Groq実呼出は使わない。生成はmock、
送信先はモックtransportのみ。
"""
import hashlib
import sqlite3
import tempfile
import unittest
from dataclasses import replace

from edge.activity_state import ActivityStateStore
from edge.contracts import Candidate
from edge.discord_adapter import MockDiscordTransport, make_sender
from edge.egress import Egress
from edge.guard import Guard
from edge.memory import MemoryStore
from integration.notes import PeriodicGenerator
from shared.signing import derive_public_key, sign_payload
from shared.wire import (Action, GenerationKind,
                         PinnedFactsBudgetExceededError, WireInstruction)

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_700_000_000.0
DAY = 86400.0
CHANNEL = "1583235478528987157"  # ノート検証
SELF_ID = "self-bot-synthetic"
USER = "user-synthetic-1"
TENANT = "tenant-synthetic"


class MockCore:
    """生成mock。文脈を捕捉し、署名付きspeak指示を返す。

    mode: speak / silence / bad_signature / pinned_budget。
    on_call は生成中の状態変化（kill switch・同意撤回）の注入用。
    """

    def __init__(self, *, mode="speak", on_call=None):
        self.mode = mode
        self.on_call = on_call
        self.calls = []

    def handle_decide(self, *, request_id, kind, context, destination,
                      now=None, delivery_action="post", **_kwargs):
        self.calls.append({
            "request_id": request_id, "kind": kind,
            "context": context, "destination": destination,
            "delivery_action": delivery_action})
        if self.on_call is not None:
            self.on_call()
        if self.mode == "pinned_budget":
            raise PinnedFactsBudgetExceededError(
                "synthetic pinned budget", pinned_lines=2,
                mandatory_tokens=3000, budget_tokens=2000)
        at = NOW if now is None else now
        if self.mode == "silence":
            action, text, deliver = Action.SILENCE, "", "silence"
            reason = "no_reason_to_speak"
        else:
            action = Action.SPEAK
            text = f"mock{kind.value}:{request_id}"
            deliver, reason = delivery_action, "scheduled_generation"
        unsigned = WireInstruction(
            tenant_id=TENANT, request_id=request_id, action=action,
            destination=destination, text=text, expires_at=at + 600,
            signature="", model="mock", estimated_yen=0.0,
            instruction_id=request_id, idempotency_key=request_id,
            delivery_action=deliver, decision_reason=reason)
        signature = sign_payload(unsigned.payload(), PRIVATE_KEY)
        if self.mode == "bad_signature":
            signature = sign_payload(
                unsigned.payload(),
                hashlib.sha256(b"other-test-key").digest())
        return replace(unsigned, signature=signature)


class FakeEscalation:
    def __init__(self):
        self.events = []

    def observe(self, kind, active, reason_code, now):
        self.events.append((kind, active, reason_code, now))


def make_generator(*, core=None, db_path=":memory:", memory=None,
                   guard=None, **over):
    transport = MockDiscordTransport()
    sent = []
    sender = make_sender(transport)

    def recording_sender(instruction):
        sent.append(instruction)
        return sender(instruction)

    memory = memory if memory is not None else MemoryStore(db_path)
    guard = guard if guard is not None else Guard(
        {CHANNEL}, max_posts_per_hour=20, max_consecutive=2)
    core = core if core is not None else MockCore()
    acks, alerts = [], []
    escalation = FakeEscalation()
    parts = dict(
        memory=memory, guard=guard,
        egress=Egress(PUBLIC_KEY, sender=recording_sender,
                      db_path=None if db_path == ":memory:" else db_path),
        core=core, verify_public_key=PUBLIC_KEY, tenant_id=TENANT,
        token="test-tenant-token-value",
        channels={GenerationKind.LONG_NOTE: CHANNEL,
                  GenerationKind.SUMMARY: CHANNEL},
        ack_sink=lambda *args: acks.append(args),
        budget_alert_sink=alerts.append,
        escalation_reporter=escalation,
        self_author_id=SELF_ID, db_path=db_path)
    parts.update(over)
    return (PeriodicGenerator(**parts), memory, guard, core,
            transport, sent, acks, alerts, escalation)


def human(memory, guard, at, text="人間の発言です"):
    memory.record(CHANNEL, USER, text, at)
    guard.note_human_activity(CHANNEL)


class TestNoteSummaryWeekLoop284(unittest.TestCase):
    def test_daily_note_weekly_summary_full_loop(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = f"{tmp}/edge.db"
            store = ActivityStateStore(db)
            guard = Guard({CHANNEL}, max_posts_per_hour=20,
                          max_consecutive=2)
            guard.set_post_time_sinks(store.append_post_time,
                                      store.prune_post_times)
            (gen, memory, guard, core, transport, sent,
             acks, _alerts, _esc) = make_generator(
                 db_path=db, guard=guard, activity_store=store)
            memory.pin_fact(CHANNEL, USER, "promise",
                            "固定事実の約束です", NOW - 8 * DAY)
            human(memory, guard, NOW - 600, "当日の話題です")

            # Day0: 日次ノート1回目＋週次要約1回目を tick で配送。
            results = gen.tick(NOW)
            self.assertEqual(
                [(r.kind, r.status, r.reason) for r in results],
                [("long_note", "delivered", "scheduled_generation"),
                 ("summary", "delivered", "scheduled_generation")])
            self.assertEqual(
                [c["delivery_action"] for c in core.calls],
                ["note", "post"])
            self.assertEqual([i.action for i in sent], ["note", "post"])
            self.assertEqual(len(transport.requests), 2)
            for req in transport.requests:
                self.assertEqual(req.channel_id, CHANNEL)
                self.assertEqual(req.mention_policy.payload()["parse"], [])
            self.assertEqual(
                [(a[1], a[2]) for a in acks],
                [(True, "delivered"), (True, "delivered")])
            # 配送本文は自発言として記憶へ記録される。
            self.assertEqual(memory.count_user(SELF_ID), 2)
            packet = memory.context_for(
                Candidate(event_id="probe", channel_id=CHANNEL,
                          author_id=SELF_ID, kind="message", text="",
                          created_at=NOW), NOW)
            self.assertTrue(any(
                i.author_id == SELF_ID and "mocksummary" in i.text
                for i in packet.items))

            # 同日再tick: 両種別とも頻度上限で生成前に閉じる。
            again = gen.tick(NOW + 60)
            self.assertEqual(
                [(r.kind, r.status, r.reason) for r in again],
                [("long_note", "skipped_frequency", "frequency_limit"),
                 ("summary", "skipped_frequency", "frequency_limit")])
            self.assertEqual(len(core.calls), 2)
            self.assertEqual(len(transport.requests), 2)

            # Day1: ノートは翌日分が配送可、要約は最小間隔3.5日で不可。
            human(memory, guard, NOW + DAY, "翌日の話題です")
            note2 = gen.generate_once(
                GenerationKind.LONG_NOTE, CHANNEL, NOW + DAY + 60)
            self.assertEqual(note2.status, "delivered", note2)
            summary_early = gen.generate_once(
                GenerationKind.SUMMARY, CHANNEL, NOW + DAY + 60)
            self.assertEqual(
                (summary_early.status, summary_early.reason),
                ("skipped_frequency", "frequency_limit"))
            self.assertEqual(len(core.calls), 3)

            # Day3.5: 要約2回目（週2回目）が配送可。直後の3回目は不可。
            human(memory, guard, NOW + 3.5 * DAY, "週半ばの話題です")
            summary2 = gen.generate_once(
                GenerationKind.SUMMARY, CHANNEL, NOW + 3.5 * DAY + 60)
            self.assertEqual(summary2.status, "delivered", summary2)
            third = gen.generate_once(
                GenerationKind.SUMMARY, CHANNEL, NOW + 3.5 * DAY + 120)
            self.assertEqual(third.status, "skipped_frequency")
            # Day6 でも窓内2件のため3回目は不可（週2回上限）。
            human(memory, guard, NOW + 6 * DAY, "週末の話題です")
            third6 = gen.generate_once(
                GenerationKind.SUMMARY, CHANNEL, NOW + 6 * DAY)
            self.assertEqual(
                (third6.status, third6.reason),
                ("skipped_frequency", "frequency_limit"))
            self.assertEqual(
                gen.delivered_count(
                    GenerationKind.SUMMARY, CHANNEL, NOW + 6 * DAY), 2)
            self.assertEqual(
                gen.delivered_count(
                    GenerationKind.LONG_NOTE, CHANNEL, NOW + DAY + 60), 1)

            # Day7経過: 最初の要約がrolling窓を抜け、次が配送可。
            human(memory, guard, NOW + 7 * DAY + 60, "翌週の話題です")
            summary3 = gen.generate_once(
                GenerationKind.SUMMARY, CHANNEL, NOW + 7 * DAY + 120)
            self.assertEqual(summary3.status, "delivered", summary3)
            self.assertEqual(memory.count_user(SELF_ID), 5)
            self.assertEqual(len(transport.requests), 5)
            status = gen.status(NOW + 7 * DAY + 120)
            self.assertEqual(
                status["kinds"]["summary"]["delivered_in_window"], 2)
            self.assertEqual(
                status["kinds"]["long_note"]["channel_id"], CHANNEL)
            # periodic scope の計上マークが全配送分 counted で残る。
            conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
            try:
                marks = conn.execute(
                    "SELECT scope, counted, COUNT(*)"
                    " FROM edge_delivery_count_marks"
                    " GROUP BY scope, counted").fetchall()
                history = conn.execute(
                    "SELECT kind, status, COUNT(*)"
                    " FROM periodic_generation"
                    " GROUP BY kind, status ORDER BY kind").fetchall()
            finally:
                conn.close()
            self.assertEqual(marks, [("periodic", 1, 5)])
            self.assertEqual(history, [("long_note", "delivered", 2),
                                       ("summary", "delivered", 3)])
            gen.close(); memory.close()

            # 再起動後も要約の頻度上限（窓内2件）が効き再生成しない。
            core2 = MockCore()
            gen2, memory2, _g2, _c2, transport2, _s2, _a2, _al2, _e2 = \
                make_generator(core=core2, db_path=db)
            try:
                blocked = gen2.generate_once(
                    GenerationKind.SUMMARY, CHANNEL, NOW + 7 * DAY + 180)
                self.assertEqual(blocked.status, "skipped_frequency")
                self.assertEqual(core2.calls, [])
                self.assertEqual(transport2.requests, [])
            finally:
                gen2.close(); memory2.close()


class TestContextBudget284(unittest.TestCase):
    def _seed_tiers(self, memory):
        memory.pin_fact(CHANNEL, USER, "safety",
                        "PINNED_FACT_MARKER", NOW - 30 * DAY)
        memory.record(CHANNEL, USER, "ARCHIVE_MARKER", NOW - 8 * DAY)
        memory.record(CHANNEL, USER, "RECENT7D_MARKER", NOW - 3 * DAY)
        memory.record(CHANNEL, USER, "TODAY_MARKER", NOW - 7200)
        memory.record(CHANNEL, USER, "IMMEDIATE_MARKER", NOW - 600)

    def test_context_tiers_note_today_summary_recent7d(self):
        gen, memory, guard, core, *_ = make_generator()
        self._seed_tiers(memory)
        human(memory, guard, NOW - 300, "直前の発言です")
        note = gen.generate_once(GenerationKind.LONG_NOTE, CHANNEL, NOW)
        self.assertEqual(note.status, "delivered", note)
        note_ctx = core.calls[-1]["context"]
        for marker in ("PINNED_FACT_MARKER", "TODAY_MARKER",
                       "IMMEDIATE_MARKER"):
            self.assertIn(marker, note_ctx)
        for marker in ("RECENT7D_MARKER", "ARCHIVE_MARKER"):
            self.assertNotIn(marker, note_ctx)
        human(memory, guard, NOW + 60, "要約前の発言です")
        summary = gen.generate_once(
            GenerationKind.SUMMARY, CHANNEL, NOW + 120)
        self.assertEqual(summary.status, "delivered", summary)
        summary_ctx = core.calls[-1]["context"]
        for marker in ("PINNED_FACT_MARKER", "RECENT7D_MARKER",
                       "TODAY_MARKER", "IMMEDIATE_MARKER"):
            self.assertIn(marker, summary_ctx)
        self.assertNotIn("ARCHIVE_MARKER", summary_ctx)

    def test_context_char_budget_drops_oldest_keeps_pinned(self):
        limits = {GenerationKind.LONG_NOTE: 150,
                  GenerationKind.SUMMARY: 150}
        gen, memory, guard, core, *_ = make_generator(
            context_char_limits=limits)
        memory.pin_fact(CHANNEL, USER, "promise",
                        "PINNED_KEEP", NOW - 30 * DAY)
        for i in range(6):
            memory.record(CHANNEL, USER,
                          f"OLD_LINE_{i}_" + "x" * 30, NOW - 7200 + i * 60)
        memory.record(CHANNEL, USER, "NEWEST_LINE", NOW - 60)
        human(memory, guard, NOW - 30, "直前です")
        result = gen.generate_once(GenerationKind.LONG_NOTE, CHANNEL, NOW)
        self.assertEqual(result.status, "delivered", result)
        ctx = core.calls[-1]["context"]
        self.assertLessEqual(len(ctx), 150)
        self.assertIn("PINNED_KEEP", ctx)
        self.assertIn("NEWEST_LINE", ctx)
        self.assertNotIn("OLD_LINE_0", ctx)

    def test_pinned_alone_over_budget_is_not_dropped(self):
        limits = {GenerationKind.LONG_NOTE: 10,
                  GenerationKind.SUMMARY: 10}
        gen, memory, guard, core, *_ = make_generator(
            context_char_limits=limits)
        memory.pin_fact(CHANNEL, USER, "safety",
                        "PINNED_LONGER_THAN_LIMIT", NOW - DAY)
        human(memory, guard, NOW - 60, "素材です")
        result = gen.generate_once(GenerationKind.LONG_NOTE, CHANNEL, NOW)
        # 固定事実は落とさず送り、最終門はゲートウェイ側に委ねる。
        self.assertEqual(result.status, "delivered", result)
        ctx = core.calls[-1]["context"]
        self.assertIn("PINNED_LONGER_THAN_LIMIT", ctx)
        self.assertNotIn("素材です", ctx)


class TestGuardReverify284(unittest.TestCase):
    def test_pinned_budget_rejection_alert_cooldown_recovery(self):
        core = MockCore(mode="pinned_budget")
        (gen, memory, guard, core, transport, _sent,
         _acks, alerts, esc) = make_generator(core=core)
        human(memory, guard, NOW - 60, "素材です")
        result = gen.generate_once(GenerationKind.SUMMARY, CHANNEL, NOW)
        self.assertEqual(
            (result.status, result.reason),
            ("rejected", "pinned_facts_budget_exceeded"))
        self.assertEqual(transport.requests, [])
        self.assertEqual(memory.count_user(SELF_ID), 0)
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0]["resource"], "pinned_facts")
        self.assertEqual(alerts[0]["mandatory_tokens"], 3000)
        self.assertIn(("pinned_budget_exceeded", True,
                       "pinned_facts_budget_exceeded", NOW), esc.events)
        # 拒否は頻度上限を消費しないが、再試行クールダウンで連打防止。
        retry = gen.generate_once(
            GenerationKind.SUMMARY, CHANNEL, NOW + 60)
        self.assertEqual(
            (retry.status, retry.reason),
            ("skipped_cooldown", "retry_cooldown"))
        self.assertEqual(len(core.calls), 1)
        core.mode = "speak"
        human(memory, guard, NOW + 3600, "回復後の素材です")
        recovered = gen.generate_once(
            GenerationKind.SUMMARY, CHANNEL, NOW + 3660)
        self.assertEqual(recovered.status, "delivered", recovered)
        self.assertIn(("pinned_budget_exceeded", False, "recovered",
                       NOW + 3660), esc.events)
        self.assertEqual(
            gen.delivered_count(GenerationKind.SUMMARY, CHANNEL,
                                NOW + 3660), 1)

    def test_kill_switch_during_generation_rejected_nack(self):
        guard = Guard({CHANNEL}, max_posts_per_hour=20,
                      max_consecutive=2)
        core = MockCore(on_call=lambda: guard.set_kill_switch(True))
        (gen, memory, guard, core, transport, _sent,
         acks, _alerts, _esc) = make_generator(core=core, guard=guard)
        human(memory, guard, NOW - 60, "素材です")
        result = gen.generate_once(GenerationKind.LONG_NOTE, CHANNEL, NOW)
        self.assertEqual((result.status, result.reason),
                         ("rejected", "kill_switch"))
        self.assertEqual(transport.requests, [])
        self.assertEqual(memory.count_user(SELF_ID), 0)
        self.assertEqual(
            acks, [(result.request_id, False,
                    "rejected:kill_switch", 0, NOW)])
        guard.set_kill_switch(False)
        core.on_call = None
        human(memory, guard, NOW + 3600, "再開後の素材です")
        recovered = gen.generate_once(
            GenerationKind.LONG_NOTE, CHANNEL, NOW + 3660)
        self.assertEqual(recovered.status, "delivered", recovered)
        self.assertEqual(len(transport.requests), 1)
        self.assertEqual(memory.count_user(SELF_ID), 1)

    def test_consent_withdrawn_during_generation_rejected_nack(self):
        consent = {"ok": True}
        core = MockCore(
            on_call=lambda: consent.__setitem__("ok", False))
        (gen, memory, guard, core, transport, _sent,
         acks, _alerts, _esc) = make_generator(
             core=core,
             consent_checker=lambda _ch, _now: consent["ok"])
        human(memory, guard, NOW - 60, "素材です")
        result = gen.generate_once(GenerationKind.SUMMARY, CHANNEL, NOW)
        self.assertEqual((result.status, result.reason),
                         ("rejected", "consent_missing"))
        self.assertEqual(transport.requests, [])
        self.assertEqual(memory.count_user(SELF_ID), 0)
        self.assertEqual(
            acks, [(result.request_id, False,
                    "rejected:consent_missing", 0, NOW)])

    def test_bad_signature_rejected_before_egress(self):
        core = MockCore(mode="bad_signature")
        (gen, memory, guard, core, transport, _sent,
         acks, _alerts, _esc) = make_generator(core=core)
        human(memory, guard, NOW - 60, "素材です")
        result = gen.generate_once(GenerationKind.LONG_NOTE, CHANNEL, NOW)
        self.assertEqual((result.status, result.reason),
                         ("rejected", "core_bad_signature"))
        self.assertEqual(transport.requests, [])
        self.assertEqual(memory.count_user(SELF_ID), 0)
        self.assertEqual(
            acks, [(result.request_id, False,
                    "rejected:core_bad_signature", 0, NOW)])


class TestNoConsume284(unittest.TestCase):
    def test_no_context_skips_without_consuming(self):
        gen, memory, guard, core, transport, *_ = make_generator()
        result = gen.generate_once(GenerationKind.LONG_NOTE, CHANNEL, NOW)
        self.assertEqual((result.status, result.reason),
                         ("skipped_no_context", "no_context"))
        self.assertEqual(core.calls, [])
        self.assertEqual(
            gen.history(GenerationKind.LONG_NOTE, CHANNEL), [])
        human(memory, guard, NOW, "素材が入りました")
        delivered = gen.generate_once(
            GenerationKind.LONG_NOTE, CHANNEL, NOW + 60)
        self.assertEqual(delivered.status, "delivered", delivered)
        self.assertEqual(len(transport.requests), 1)

    def test_silence_no_post_no_memory_no_frequency(self):
        core = MockCore(mode="silence")
        gen, memory, guard, core, transport, *_ = make_generator(
            core=core)
        human(memory, guard, NOW - 60, "素材です")
        result = gen.generate_once(GenerationKind.SUMMARY, CHANNEL, NOW)
        self.assertEqual((result.status, result.reason),
                         ("silence", "no_reason_to_speak"))
        self.assertEqual(transport.requests, [])
        self.assertEqual(memory.count_user(SELF_ID), 0)
        self.assertEqual(
            gen.delivered_count(GenerationKind.SUMMARY, CHANNEL, NOW), 0)
        core.mode = "speak"
        human(memory, guard, NOW + 3600, "次の素材です")
        delivered = gen.generate_once(
            GenerationKind.SUMMARY, CHANNEL, NOW + 3660)
        self.assertEqual(delivered.status, "delivered", delivered)
        self.assertEqual(len(transport.requests), 1)


if __name__ == "__main__":
    unittest.main()
