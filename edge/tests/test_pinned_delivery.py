"""確認質問配送レーン・再提示間隔の検証（レーンB第6波）。合成データのみ。"""
import unittest

from edge.guard import Guard
from edge.contracts import Instruction
from edge.pinned_delivery import (DAY, ConfirmationDeliveryLane)
from shared.wire import confirmation_prompt, is_confirmation_prompt

NOW = 1_800_000_000.0


def candidate(cid=1, proposer="guest-a", subject="guest-a",
              channel="c1", expires=None):
    return {"id": cid, "channel_id": channel, "subject_id": subject,
            "proposer_id": proposer, "category": "safety",
            "text": "卵のアレルギーです", "kind": "pin",
            "status": "pending", "expires_at": expires or NOW + 7 * DAY}


class RoutingTests(unittest.TestCase):
    def test_self_proposal_goes_to_channel(self):
        lane = ConfirmationDeliveryLane()
        row = lane.enqueue(candidate(), NOW)
        self.assertEqual((row["lane"], row["destination"]),
                         ("channel", "c1"))

    def test_third_party_proposal_goes_to_subject_dm_only(self):
        lane = ConfirmationDeliveryLane()
        row = lane.enqueue(candidate(proposer="guest-b"), NOW)
        self.assertEqual((row["lane"], row["destination"]),
                         ("dm", "dm:guest-a"))

    def test_enqueue_is_idempotent(self):
        lane = ConfirmationDeliveryLane()
        lane.enqueue(candidate(), NOW)
        row = lane.enqueue(candidate(), NOW + 100)
        self.assertEqual(row["created_at"], NOW)
        self.assertEqual(len(lane.due(NOW + 100)), 1)


class RePresentationTests(unittest.TestCase):
    def test_schedule_immediate_1d_3d_then_exhausted(self):
        lane = ConfirmationDeliveryLane()
        lane.enqueue(candidate(), NOW)
        seen = []
        def deliver(row):
            seen.append(row["presentations"])
            return "delivered"
        self.assertEqual(len(lane.tick(NOW, deliver)), 1)
        self.assertEqual(lane.tick(NOW + 3600, deliver), [])
        self.assertEqual(lane.tick(NOW + DAY - 1, deliver), [])
        self.assertEqual(len(lane.tick(NOW + DAY, deliver)), 1)
        self.assertEqual(lane.tick(NOW + 2 * DAY, deliver), [])
        self.assertEqual(len(lane.tick(NOW + 3 * DAY, deliver)), 1)
        # 3回提示後は候補失効（7日）まで提示しない。
        self.assertEqual(lane.tick(NOW + 5 * DAY, deliver), [])
        self.assertEqual(seen, [0, 1, 2])
        self.assertEqual(lane.status_of(1)["status"], "exhausted")

    def test_expired_candidate_is_never_presented(self):
        lane = ConfirmationDeliveryLane()
        lane.enqueue(candidate(expires=NOW + 2 * DAY), NOW)
        self.assertEqual(len(lane.tick(NOW, lambda r: "delivered")), 1)
        self.assertEqual(lane.tick(NOW + 2 * DAY, lambda r: "delivered"),
                         [])
        self.assertEqual(lane.status_of(1)["status"], "expired")

    def test_failure_backs_off_without_counting_presentation(self):
        lane = ConfirmationDeliveryLane()
        lane.enqueue(candidate(), NOW)
        out = lane.tick(NOW, lambda r: "egress:dead_letter")
        self.assertEqual(out[0]["presentations"], 0)
        self.assertEqual(out[0]["failures"], 1)
        self.assertEqual(lane.tick(NOW + 1800, lambda r: "delivered"), [])
        out = lane.tick(NOW + 3600, lambda r: "delivered")
        self.assertEqual(out[0]["presentations"], 1)
        self.assertEqual(out[0]["failures"], 0)

    def test_repeated_failure_is_visible_and_stops(self):
        lane = ConfirmationDeliveryLane(max_failures=2)
        lane.enqueue(candidate(), NOW)
        lane.tick(NOW, lambda r: "error:Boom")
        lane.tick(NOW + 3600, lambda r: "error:Boom")
        self.assertEqual(lane.status_of(1)["status"], "failed")
        self.assertEqual(lane.tick(NOW + 7200, lambda r: "delivered"), [])

    def test_close_and_delete_subject(self):
        lane = ConfirmationDeliveryLane()
        lane.enqueue(candidate(cid=1), NOW)
        lane.enqueue(candidate(cid=2, proposer="guest-b"), NOW)
        lane.close(1, "confirmed")
        self.assertEqual([r["candidate_id"] for r in lane.due(NOW)], [2])
        self.assertEqual(lane.delete_subject("guest-a"), 2)
        self.assertIsNone(lane.status_of(2))


class MechanicalGuardTests(unittest.TestCase):
    def _instruction(self, channel):
        return Instruction("i1", "k1", "post", channel,
                           confirmation_prompt("safety", "卵のアレルギー"),
                           NOW + 120)

    def test_dm_and_allowed_channel_pass_other_channel_blocked(self):
        guard = Guard({"c1"})
        self.assertTrue(guard.verify_mechanical(
            self._instruction("c1"), NOW).allowed)
        self.assertTrue(guard.verify_mechanical(
            self._instruction("dm:guest-a"), NOW).allowed)
        verdict = guard.verify_mechanical(self._instruction("c9"), NOW)
        self.assertEqual((verdict.allowed, verdict.reason),
                         (False, "channel_not_allowed"))

    def test_kill_switch_blocks_mechanical_lane(self):
        guard = Guard({"c1"})
        guard.set_kill_switch(True)
        verdict = guard.verify_mechanical(
            self._instruction("dm:guest-a"), NOW)
        self.assertEqual(verdict.reason, "kill_switch")

    def test_frequency_limit_does_not_block_mechanical_lane(self):
        guard = Guard({"c1"}, max_posts_per_hour=1, max_consecutive=1)
        guard.note_posted("c1", NOW)
        self.assertTrue(guard.verify_mechanical(
            self._instruction("c1"), NOW).allowed)
        # 通常経路は同じ状態で止まる（対照）。
        self.assertFalse(guard.verify(self._instruction("c1"), NOW).allowed)


class PromptTemplateTests(unittest.TestCase):
    def test_generated_prompt_matches_template(self):
        for kind in ("pin", "unpin"):
            text = confirmation_prompt("safety", "卵のアレルギーです", kind)
            self.assertTrue(is_confirmation_prompt(text))

    def test_free_text_and_tampered_template_rejected(self):
        self.assertFalse(is_confirmation_prompt("自由文を送ってください"))
        text = confirmation_prompt("safety", "卵のアレルギーです")
        self.assertFalse(is_confirmation_prompt(text + "追加の自由文"))
        self.assertFalse(is_confirmation_prompt(
            text.replace("safety", "unknown")))


if __name__ == "__main__":
    unittest.main()
