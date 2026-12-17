"""固定事実の判定・登録フロー検証（レーンB第5波）。合成データのみ。"""
import unittest

from edge.memory import MemoryStore
from edge.pinned_classifier import classify
from edge.pinned_registration import OPERATOR, PinnedFactRegistry

NOW = 1_800_000_000.0
DAY = 86400.0


def make():
    mem = MemoryStore()
    return mem, PinnedFactRegistry(mem)


class ClassifierTests(unittest.TestCase):
    def test_self_allergy_auto(self):
        r = classify("私はナッツ類のアレルギーです。覚えておいてください")
        self.assertEqual((r.category, r.decision), ("safety", "auto"))

    def test_self_prohibition_auto(self):
        r = classify("夜中は連絡しないでください")
        self.assertEqual((r.category, r.decision), ("prohibition", "auto"))

    def test_preference_only_rejected(self):
        r = classify("私はピーマンが嫌いです")
        self.assertEqual(r.decision, "reject")

    def test_hypothetical_and_question_rejected(self):
        self.assertEqual(
            classify("もしアレルギーだったら大変ですね").decision, "reject")
        self.assertEqual(
            classify("アレルギーはありますか？").decision, "reject")

    def test_negation_routes_to_unpin_confirmation(self):
        r = classify("ナッツのアレルギーは治りました")
        self.assertEqual(r.decision, "confirm")
        self.assertIn("route:unpin_or_correct", r.reasons)

    def test_third_party_and_hearsay_confirm(self):
        self.assertEqual(
            classify("彼は卵のアレルギーです",
                     actor_role="third_party").decision, "confirm")
        self.assertEqual(
            classify("卵のアレルギーだと言っていた").decision, "confirm")

    def test_promise_reservation_self_confirm(self):
        self.assertEqual(
            classify("次回無料を約束してください").decision, "confirm")
        self.assertEqual(
            classify("12月25日19時に予約確定でお願いします").decision,
            "confirm")

    def test_operator_and_system_auto(self):
        self.assertEqual(classify("次回1杯無料を約束",
                                  actor_role="operator").decision, "auto")
        self.assertEqual(classify("予約確定 12月25日19時 4名",
                                  actor_role="system").decision, "auto")


class RegistrationFlowTests(unittest.TestCase):
    def test_auto_register_then_context(self):
        mem, reg = make()
        out = reg.propose("c1", "guest-a", "guest-a",
                          "私はナッツ類のアレルギーです", NOW)
        self.assertEqual(out["decision"], "auto")
        facts = mem.pinned_facts_for("c1", now=NOW)
        self.assertEqual(len(facts), 1)
        self.assertEqual(facts[0].tier, "pinned:safety")

    def test_third_party_needs_subject_confirmation(self):
        mem, reg = make()
        out = reg.propose("c1", "guest-b", "guest-a",
                          "guest-aは卵のアレルギーです", NOW)
        self.assertEqual(out["decision"], "confirm")
        self.assertEqual(mem.pinned_facts_for("c1", now=NOW), ())
        with self.assertRaises(PermissionError):
            reg.confirm(out["candidate_id"], "guest-b", NOW)
        done = reg.confirm(out["candidate_id"], "guest-a", NOW)
        self.assertEqual(done["decision"], "confirmed")
        self.assertEqual(len(mem.pinned_facts_for("c1", now=NOW)), 1)

    def test_candidate_expiry_cannot_confirm(self):
        mem, reg = make()
        out = reg.propose("c1", "guest-a", "guest-a",
                          "次回無料を約束してください", NOW)
        with self.assertRaises(ValueError):
            reg.confirm(out["candidate_id"], OPERATOR, NOW + 8 * DAY)
        self.assertEqual(reg.pending_candidates("c1", NOW + 8 * DAY), ())

    def test_negation_does_not_auto_unpin(self):
        mem, reg = make()
        reg.propose("c1", "guest-a", "guest-a",
                    "私はナッツ類のアレルギーです", NOW)
        out = reg.propose("c1", "guest-a", "guest-a",
                          "ナッツのアレルギーは治りました", NOW + DAY)
        self.assertEqual(out["decision"], "confirm")
        # 確認前は安全事実が残る
        self.assertEqual(len(mem.pinned_facts_for("c1", now=NOW)), 1)
        reg.confirm(out["candidate_id"], "guest-a", NOW + DAY)
        self.assertEqual(mem.pinned_facts_for("c1", now=NOW), ())

    def test_unpin_authorization_and_audit(self):
        mem, reg = make()
        out = reg.propose("c1", "guest-a", "guest-a",
                          "私はナッツ類のアレルギーです", NOW)
        with self.assertRaises(PermissionError):
            reg.unpin("c1", out["fact_id"], "guest-b", NOW, "誤登録")
        self.assertTrue(reg.unpin("c1", out["fact_id"], "guest-a", NOW,
                                  "誤登録のため解除"))
        actions = [a["action"] for a in reg.audit_trail()]
        self.assertEqual(actions, ["auto_register", "unpin"])

    def test_correct_replaces_without_gap_on_failure(self):
        mem, reg = make()
        out = reg.propose("c1", "guest-a", "guest-a",
                          "私はナッツ類のアレルギーです", NOW)
        new_id = reg.correct("c1", out["fact_id"],
                             "私はピーナッツだけアレルギーです",
                             "guest-a", NOW, "範囲を訂正")
        facts = mem.pinned_facts_for("c1", now=NOW)
        self.assertEqual(len(facts), 1)
        self.assertIn("ピーナッツだけ", facts[0].text)
        with self.assertRaises(ValueError):
            reg.correct("c1", new_id, "あ" * 501, "guest-a", NOW, "x")
        # 失敗時は旧事実が残る
        self.assertEqual(len(mem.pinned_facts_for("c1", now=NOW)), 1)

    def test_system_reservation_expiry(self):
        mem, reg = make()
        reg.propose_system("c1", "guest-a", "reservation",
                           "12月25日19時 4名 窓際 予約確定", NOW,
                           expires_at=NOW + DAY)
        self.assertEqual(len(mem.pinned_facts_for("c1", now=NOW)), 1)
        self.assertEqual(
            mem.pinned_facts_for("c1", now=NOW + 2 * DAY), ())
        with self.assertRaises(ValueError):
            reg.propose_system("c1", "guest-a", "reservation", "予約確定",
                               NOW, expires_at=NOW - 1)

    def test_operator_explicit_and_delete_subject(self):
        mem, reg = make()
        with self.assertRaises(PermissionError):
            reg.register_explicit("c1", "guest-a", "promise",
                                  "次回1杯無料を約束", NOW,
                                  actor_id="guest-a")
        reg.register_explicit("c1", "guest-a", "promise",
                              "次回1杯無料を約束", NOW,
                              expires_at=NOW + 30 * DAY)
        reg.propose("c1", "guest-b", "guest-a",
                    "guest-aは卵のアレルギーです", NOW)
        self.assertEqual(reg.delete_subject("guest-a", NOW), 1)
        self.assertEqual(reg.pending_candidates("c1", NOW), ())
        self.assertTrue(all(a["subject_id"] != "guest-a"
                            for a in reg.audit_trail()))


if __name__ == "__main__":
    unittest.main()
