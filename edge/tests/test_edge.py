import hashlib
import ast
import pathlib
import unittest
from dataclasses import replace

from edge.candidate import CandidateExtractor
from edge.consent import ConsentStore
from edge.contracts import Instruction
from edge.egress import Egress
from edge.guard import Guard
from edge.memory import MemoryStore
from shared.signing import derive_public_key, sign_payload

# テスト専用ダミー鍵ペア。秘密鍵はCore側、公開鍵だけEdge側へ渡す。
PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_700_000_000.0


def event(**over):
    base = {"event_id": "e1", "channel_id": "c1", "author_id": "u1",
            "text": "こんにちは", "created_at": NOW}
    base.update(over)
    return base


def sign_instruction(instruction):
    """Core役の署名（テスト専用）。Edge本番コードに署名手段は無い。"""
    return replace(
        instruction,
        signature=sign_payload(instruction.payload(), PRIVATE_KEY))


def instruction(**over):
    base = dict(instruction_id="i1", idempotency_key="k1", action="post",
                channel_id="c1", text="返信です", expires_at=NOW + 600)
    base.update(over)
    return sign_instruction(Instruction(**base))


class TestCandidate(unittest.TestCase):
    def setUp(self):
        self.ex = CandidateExtractor({"c1"}, self_author_id="self")

    def test_mention_priority(self):
        got = self.ex.extract(event(mentions_self=True))
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0].kind, "mention")
        self.assertEqual(got[0].priority, 100)

    def test_rejects_out_of_scope(self):
        self.assertEqual(self.ex.extract(event(channel_id="other")), [])
        self.assertEqual(self.ex.extract(event(author_id="self")), [])
        self.assertEqual(self.ex.extract(event(is_bot=True)), [])
        self.assertEqual(self.ex.extract(event(text="  ")), [])
        self.assertEqual(self.ex.extract({}), [])

    def test_dedupe_after_mark_processed(self):
        self.assertEqual(len(self.ex.extract(event())), 1)
        self.ex.mark_processed("e1")
        self.assertEqual(self.ex.extract(event()), [])


class TestMemory(unittest.TestCase):
    def test_tier_budget_and_order(self):
        mem = MemoryStore(tier_budgets={"immediate": 10, "today": 10,
                                        "recent_7d": 10, "archive": 10})
        mem.record("c1", "u1", "直前です", NOW - 60)
        mem.record("c1", "u1", "今日です", NOW - 7200)
        mem.record("c1", "u1", "古いです", NOW - 30 * 86400)
        mem.record("c2", "u1", "別チャンネル", NOW - 60)
        cand = CandidateExtractor({"c1"}).extract(event())[0]
        packet = mem.context_for(cand, NOW)
        tiers = [i.tier for i in packet.items]
        self.assertEqual(tiers, ["archive", "today", "immediate"])
        self.assertLessEqual(packet.total_chars, 40)

    def test_budget_truncates(self):
        mem = MemoryStore(tier_budgets={"immediate": 5, "today": 0,
                                        "recent_7d": 0, "archive": 0})
        mem.record("c1", "u1", "12345", NOW - 10)
        mem.record("c1", "u1", "67890", NOW - 20)
        cand = CandidateExtractor({"c1"}).extract(event())[0]
        packet = mem.context_for(cand, NOW)
        self.assertEqual(len(packet.items), 1)
        self.assertEqual(packet.items[0].text, "12345")

    def test_delete_user(self):
        mem = MemoryStore()
        mem.record("c1", "u1", "a", NOW)
        mem.record("c1", "u2", "b", NOW)
        self.assertEqual(mem.delete_user("u1"), 1)
        self.assertEqual(mem.count(), 1)


class TestConsent(unittest.TestCase):
    def test_grant_revoke_immediate(self):
        store = ConsentStore()
        self.assertFalse(store.is_consented("u1", "voice"))
        store.grant("u1", "voice", NOW)
        self.assertTrue(store.is_consented("u1", "voice"))
        store.revoke("u1", "voice", NOW + 1)
        self.assertFalse(store.is_consented("u1", "voice"))
        self.assertEqual([h["action"] for h in store.history("u1", "voice")],
                         ["grant", "revoke"])

    def test_scope_isolation(self):
        store = ConsentStore()
        store.grant("u1", "voice", NOW)
        self.assertFalse(store.is_consented("u1", "text"))
        self.assertFalse(store.is_consented("u2", "voice"))


class TestGuard(unittest.TestCase):
    def setUp(self):
        self.guard = Guard({"c1"}, max_posts_per_hour=3, max_consecutive=2)
        self.cand = CandidateExtractor({"c1"}).extract(event())[0]

    def test_precheck_channel(self):
        self.assertTrue(self.guard.precheck(self.cand, NOW).allowed)
        other = CandidateExtractor({"c9"}).extract(
            event(channel_id="c9"))[0]
        verdict = self.guard.precheck(other, NOW)
        self.assertFalse(verdict.allowed)
        self.assertEqual(verdict.reason, "channel_not_allowed")

    def test_consecutive_and_frequency(self):
        self.guard.note_posted("c1", NOW)
        self.guard.note_posted("c1", NOW)
        self.assertEqual(self.guard.precheck(self.cand, NOW).reason,
                         "consecutive_limit")
        self.guard.note_human_activity("c1")
        self.assertTrue(self.guard.precheck(self.cand, NOW).allowed)
        self.guard.note_posted("c1", NOW)
        self.assertEqual(self.guard.precheck(self.cand, NOW).reason,
                         "frequency_limit")
        # 1時間経過で頻度枠は空く
        self.guard.note_human_activity("c1")
        self.assertTrue(self.guard.precheck(self.cand, NOW + 3601).allowed)

    def test_verify_instruction(self):
        self.assertTrue(self.guard.verify(instruction(), NOW).allowed)
        self.assertEqual(
            self.guard.verify(instruction(), NOW, consent_ok=False).reason,
            "consent_missing")
        self.assertEqual(
            self.guard.verify(instruction(expires_at=NOW - 1), NOW).reason,
            "expired")
        self.assertEqual(
            self.guard.verify(instruction(channel_id="c9"), NOW).reason,
            "channel_not_allowed")
        silence = instruction(action="silence", text="")
        self.assertTrue(self.guard.verify(silence, NOW).allowed)

    def test_kill_switch(self):
        self.guard.set_kill_switch(True)
        self.assertEqual(self.guard.precheck(self.cand, NOW).reason,
                         "kill_switch")
        self.assertFalse(self.guard.verify(instruction(), NOW).allowed)


class TestEgress(unittest.TestCase):
    def test_deliver_and_idempotent(self):
        egress = Egress(PUBLIC_KEY)
        ack = egress.deliver(instruction(), NOW)
        self.assertTrue(ack.ok)
        self.assertEqual(ack.status, "delivered")
        again = egress.deliver(instruction(), NOW)
        self.assertEqual(again.status, "duplicate")
        self.assertEqual(len(egress.sent), 1)

    def test_unsigned_and_tampered_rejected(self):
        egress = Egress(PUBLIC_KEY)
        unsigned = Instruction("i1", "k1", "post", "c1", "x", NOW + 60)
        self.assertEqual(egress.deliver(unsigned, NOW).status, "rejected")
        signed = instruction()
        # 本文改竄・宛先すり替え・有効期限改竄・冪等キー改竄は
        # すべて共通署名対象に含まれるため拒否される。
        for tampered in (
            replace(signed, text="改竄"),
            replace(signed, channel_id="c9"),
            replace(signed, expires_at=NOW + 99999),
            replace(signed, idempotency_key="other-key"),
            replace(signed, action="note"),
        ):
            self.assertEqual(egress.deliver(tampered, NOW).detail,
                             "bad_signature")
        self.assertEqual(egress.sent, [])

    def test_missing_key_and_expired(self):
        egress = Egress(PUBLIC_KEY)
        no_key = sign_instruction(
            Instruction("i1", "", "post", "c1", "x", NOW + 60))
        self.assertEqual(egress.deliver(no_key, NOW).detail,
                         "missing_idempotency_key")
        self.assertEqual(
            egress.deliver(instruction(expires_at=NOW - 1), NOW).detail,
            "expired")

    def test_dead_letter_does_not_block_next(self):
        calls = {"n": 0}

        def flaky(inst):
            calls["n"] += 1
            if inst.idempotency_key == "bad":
                raise RuntimeError("boom")

        egress = Egress(PUBLIC_KEY, sender=flaky, max_attempts=2)
        bad = instruction(instruction_id="i-bad", idempotency_key="bad")
        ack = egress.deliver(bad, NOW)
        self.assertEqual(ack.status, "dead_letter")
        self.assertEqual(ack.attempts, 2)
        good = instruction(instruction_id="i-good", idempotency_key="good")
        self.assertTrue(egress.deliver(good, NOW).ok)
        self.assertEqual(len(egress.dead_letters()), 1)


class TestIntegrationFlow(unittest.TestCase):
    def test_candidate_to_egress(self):
        extractor = CandidateExtractor({"c1"})
        memory = MemoryStore()
        consent = ConsentStore()
        guard = Guard({"c1"})
        egress = Egress(PUBLIC_KEY)

        consent.grant("u1", "voice", NOW)
        cand = extractor.extract(event(mentions_self=True))[0]
        memory.record(cand.channel_id, cand.author_id, cand.text, NOW)
        self.assertTrue(guard.precheck(cand, NOW).allowed)
        packet = memory.context_for(cand, NOW)
        self.assertEqual(len(packet.items), 1)

        inst = instruction()
        verdict = guard.verify(
            inst, NOW, consent_ok=consent.is_consented("u1", "voice"))
        self.assertTrue(verdict.allowed)
        ack = egress.deliver(inst, NOW)
        self.assertTrue(ack.ok)
        guard.note_posted("c1", NOW)
        extractor.mark_processed(cand.event_id)
        self.assertEqual(extractor.extract(event()), [])


class TestModuleBoundaries(unittest.TestCase):
    def test_no_circular_or_cross_imports(self):
        root = pathlib.Path(__file__).resolve().parent.parent
        modules = ["candidate", "memory", "consent", "guard", "egress"]
        for name in modules:
            tree = ast.parse((root / f"{name}.py").read_text("utf-8"))
            imported = set()
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and node.level == 1:
                    imported.add(node.module)
            # 依存は contracts のみ。他モジュールへの直接依存は禁止。
            self.assertLessEqual(imported, {"contracts"},
                                 f"{name} imports {imported}")
        # contracts が依存してよいのは共有署名契約だけである。
        tree = ast.parse((root / "contracts.py").read_text("utf-8"))
        absolute = {
            node.module.split(".")[0]
            for node in ast.walk(tree)
            if isinstance(node, ast.ImportFrom) and node.level == 0
            and node.module
        }
        self.assertLessEqual(absolute, {"__future__", "dataclasses", "typing", "shared"})


if __name__ == "__main__":
    unittest.main()
