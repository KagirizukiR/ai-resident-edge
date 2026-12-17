"""バースト到着時の連続制限と、配送直前拒否のnack返却の回帰テスト。

第235波ソーク（入口2プロセス・合成100件）で発見した欠陥の固定:
検知（prepare）が生成・配送より先行すると、人間の発言による連続
カウントのリセットが投稿より前にまとめて起き、メンション6件の
バーストで2件だけ配送され残り4件が consecutive_limit で拒否された
（生成上限は6件分消費）。さらに拒否分はackが返らず、Core側では
配送結果不明のまま滞留した。

契約: 宛先あり（メンション／返信）は連続制限の対象外（Core側の
自由意志・沈黙一次判定と同一）。宛先なしの自走投稿は連続制限で
止まる。decide成立後の配送拒否は nack（rejected:<理由コード>）を
ack_sinkへ必ず渡す。
"""
import hashlib
import unittest
from dataclasses import replace

from edge.candidate import CandidateExtractor
from edge.consent import ConsentStore
from edge.contracts import Instruction
from edge.egress import Egress
from edge.guard import Guard
from edge.memory import MemoryStore
from integration.adapter import IntegrationAdapter
from integration.notes import PeriodicGenerator
from shared.signing import derive_public_key, sign_payload
from shared.wire import Action, GenerationKind, WireInstruction

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_700_000_000.0
TENANT = "tenant-a"


def signed_wire(request_id, *, destination="c1", delivery_action="post",
                text="応答です", now=NOW):
    unsigned = WireInstruction(
        tenant_id=TENANT, request_id=request_id, action=Action.SPEAK,
        destination=destination, text=text, expires_at=now + 600,
        signature="", model="haiku", estimated_yen=0.001,
        instruction_id=request_id, idempotency_key=request_id,
        delivery_action=delivery_action)
    return replace(unsigned,
                   signature=sign_payload(unsigned.payload(), PRIVATE_KEY))


class FakeCore:
    """署名付きspeak指示だけを返すCore役。"""

    def handle_decide(self, *, request_id, destination, now=None,
                      delivery_action="post", **_kwargs):
        return signed_wire(request_id, destination=destination,
                           delivery_action=delivery_action,
                           now=NOW if now is None else now)


def mention(event_id):
    return {"event_id": event_id, "channel_id": "c1", "author_id": "u1",
            "text": "質問です", "created_at": NOW, "mentions_self": True}


def make_adapter(guard=None):
    acks = []
    parts = dict(
        extractor=CandidateExtractor({"c1"}, self_author_id="self"),
        memory=MemoryStore(), consent=ConsentStore(),
        guard=guard or Guard({"c1"}, max_posts_per_hour=30,
                             max_consecutive=2),
        egress=Egress(PUBLIC_KEY), core=FakeCore(),
        verify_public_key=PUBLIC_KEY, tenant_id=TENANT, token="t",
        ack_sink=lambda *args: acks.append(args))
    return IntegrationAdapter(**parts), parts, acks


class TestGuardAddressedConsecutive(unittest.TestCase):
    def instruction(self, **over):
        base = dict(instruction_id="i1", idempotency_key="k1",
                    action="post", channel_id="c1", text="返信です",
                    expires_at=NOW + 600)
        base.update(over)
        unsigned = Instruction(**base)
        return replace(unsigned, signature=sign_payload(
            unsigned.payload(), PRIVATE_KEY))

    def test_addressed_exempt_autonomous_blocked(self):
        guard = Guard({"c1"}, max_posts_per_hour=30, max_consecutive=2)
        guard.note_posted("c1", NOW)
        guard.note_posted("c1", NOW)
        self.assertEqual(
            guard.verify(self.instruction(), NOW).reason,
            "consecutive_limit")
        self.assertTrue(guard.verify(
            self.instruction(), NOW, addressed=True).allowed)

    def test_addressed_still_frequency_and_kill_limited(self):
        guard = Guard({"c1"}, max_posts_per_hour=2, max_consecutive=2)
        guard.note_posted("c1", NOW)
        guard.note_posted("c1", NOW)
        self.assertEqual(
            guard.verify(self.instruction(), NOW,
                         addressed=True).reason, "frequency_limit")
        guard.set_kill_switch(True)
        self.assertEqual(
            guard.verify(self.instruction(), NOW,
                         addressed=True).reason, "kill_switch")

    def test_precheck_mention_exempt_message_blocked(self):
        guard = Guard({"c1"}, max_posts_per_hour=30, max_consecutive=2)
        guard.note_posted("c1", NOW)
        guard.note_posted("c1", NOW)
        extractor = CandidateExtractor({"c1"})
        mention_cand = extractor.extract(mention("m1"))[0]
        self.assertTrue(guard.precheck(mention_cand, NOW).allowed)
        message_cand = extractor.extract(
            {"event_id": "x1", "channel_id": "c1", "author_id": "u1",
             "text": "独り言", "created_at": NOW})[0]
        self.assertEqual(guard.precheck(message_cand, NOW).reason,
                         "consecutive_limit")


class TestBurstMentions(unittest.TestCase):
    def test_prepare_ahead_burst_all_delivered(self):
        adapter, parts, acks = make_adapter()
        # 検知が生成・配送より先行する形を再現する。
        prepared = [adapter.prepare(mention(f"m{i}"), NOW)
                    for i in range(6)]
        results = [adapter.decide_and_deliver(p, NOW) for p in prepared]
        self.assertEqual([r.status for r in results],
                         ["delivered"] * 6)
        self.assertEqual(len(parts["egress"].sent), 6)
        self.assertEqual(
            [(a[0], a[1], a[2]) for a in acks],
            [(f"m{i}", True, "delivered") for i in range(6)])


class TestNackAfterDecide(unittest.TestCase):
    def test_guard_reject_returns_nack(self):
        adapter, parts, acks = make_adapter()
        prepared = adapter.prepare(mention("m1"), NOW)
        instruction = adapter.request_core(prepared, NOW)
        parts["guard"].set_kill_switch(True)
        result = adapter.deliver(prepared, instruction, NOW)
        self.assertEqual(result.status, "rejected")
        self.assertEqual(result.reason, "kill_switch")
        self.assertEqual(acks, [("m1", False, "rejected:kill_switch",
                                 0, NOW)])
        self.assertEqual(adapter.ack_log,
                         [{"request_id": "m1", "ok": False,
                           "status": "rejected:kill_switch"}])
        self.assertEqual(parts["egress"].sent, [])

    def test_bad_signature_returns_nack(self):
        adapter, parts, acks = make_adapter()
        prepared = adapter.prepare(mention("m1"), NOW)
        instruction = replace(adapter.request_core(prepared, NOW),
                              text="改竄された本文")
        result = adapter.deliver(prepared, instruction, NOW)
        self.assertEqual(result.status, "rejected")
        self.assertEqual(result.reason, "core_bad_signature")
        self.assertEqual(acks, [("m1", False,
                                 "rejected:core_bad_signature", 0, NOW)])

    def test_periodic_guard_block_skips_before_generation(self):
        # 生成前のguard事前判定で止まるため、decide未成立で
        # 生成上限を消費せず、nackも不要（滞留を作らない）。
        # 生成中にkill switchが入った場合は配送直前の再検証が
        # 閉じてnackを返す従来経路が残る。
        acks = []
        memory = MemoryStore()
        memory.record("c1", "u1", "今日の話題", NOW - 60)
        guard = Guard({"c1"}, max_posts_per_hour=30, max_consecutive=2)
        guard.set_kill_switch(True)
        generator = PeriodicGenerator(
            memory=memory, guard=guard, egress=Egress(PUBLIC_KEY),
            core=FakeCore(), verify_public_key=PUBLIC_KEY,
            tenant_id=TENANT, token="t",
            channels={GenerationKind.SUMMARY: "c1"},
            ack_sink=lambda *args: acks.append(args))
        result = generator.generate_once(
            GenerationKind.SUMMARY, "c1", NOW)
        self.assertEqual(result.status, "skipped_guard")
        self.assertEqual(result.reason, "kill_switch")
        self.assertEqual(acks, [])


if __name__ == "__main__":
    unittest.main()
