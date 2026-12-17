"""edge.memory 固定事実（pinned facts）の検証（レーンB第4波）。

合成データのみ。固定事実が鮮度・階層予算・保持期間パージによらず
文脈へ常時入り、解除は明示操作と削除請求だけであることを固定する。
"""
import unittest

from edge.contracts import Candidate
from edge.memory import MemoryStore

NOW = 1_800_000_000.0
DAY = 86400.0
ALLERGY = "ピーナッツとアーモンドなどナッツ類のアレルギー。ナッツ類は出さない。"


def candidate(channel="c1"):
    return Candidate(event_id="e1", channel_id=channel, author_id="guest-a",
                     kind="mention", text="おやつを勧めてください",
                     created_at=NOW)


class PinnedMemoryTests(unittest.TestCase):
    def test_old_pinned_fact_always_in_context(self):
        # 階層予算ゼロでも、1年前登録の固定事実は常時入る。
        mem = MemoryStore(tier_budgets={"immediate": 0, "today": 0,
                                        "recent_7d": 0, "archive": 0})
        mem.pin_fact("c1", "guest-a", "safety", ALLERGY, NOW - 365 * DAY)
        mem.record("c1", "staff", "本日の案内", NOW - 60)
        packet = mem.context_for(candidate(), NOW)
        self.assertEqual([i.tier for i in packet.items], ["pinned:safety"])
        self.assertIn("アレルギー", packet.items[0].text)
        self.assertEqual(packet.pinned_chars, len(ALLERGY))
        self.assertEqual(packet.total_chars, len(ALLERGY))

    def test_pinned_not_subject_to_recent_limit_or_channel_leak(self):
        mem = MemoryStore()
        mem.pin_fact("c1", "guest-a", "reservation",
                     "12月25日4名窓際で確定。", NOW - 90 * DAY)
        for i in range(600):
            mem.record("c1", "staff", f"案内{i}", NOW - i)
        packet = mem.context_for(candidate(), NOW)
        self.assertEqual(packet.items[0].tier, "pinned:reservation")
        other = mem.context_for(candidate("c2"), NOW)
        self.assertFalse(any(i.tier.startswith("pinned")
                             for i in other.items))

    def test_purge_expired_keeps_pinned_unpin_removes(self):
        mem = MemoryStore()
        fact_id = mem.pin_fact("c1", "guest-a", "safety", ALLERGY,
                               NOW - 365 * DAY)
        mem.record("c1", "staff", "古い案内", NOW - 365 * DAY)
        self.assertEqual(mem.purge_expired(NOW), 1)  # 記憶だけ消える
        self.assertEqual(len(mem.pinned_facts_for("c1")), 1)
        self.assertTrue(mem.unpin_fact(fact_id))
        self.assertFalse(mem.unpin_fact(fact_id))
        self.assertEqual(mem.pinned_facts_for("c1"), ())

    def test_delete_user_removes_own_pinned_only(self):
        mem = MemoryStore()
        mem.pin_fact("c1", "guest-a", "safety", ALLERGY, NOW)
        mem.pin_fact("c1", "guest-b", "promise", "次回1杯無料を約束。", NOW)
        mem.record("c1", "guest-a", "こんにちは", NOW)
        self.assertEqual(mem.delete_user("guest-a"), 2)  # 記憶1+固定1
        remaining = mem.pinned_facts_for("c1")
        self.assertEqual([i.author_id for i in remaining], ["guest-b"])

    def test_registration_validation_and_idempotence(self):
        mem = MemoryStore(pinned_char_budget=50, pinned_max_facts=2)
        fact_id = mem.pin_fact("c1", "guest-a", "safety", ALLERGY, NOW)
        self.assertEqual(
            mem.pin_fact("c1", "guest-a", "safety", ALLERGY, NOW), fact_id)
        with self.assertRaises(ValueError):
            mem.pin_fact("c1", "guest-a", "unknown", "事実", NOW)
        with self.assertRaises(ValueError):
            mem.pin_fact("c1", "guest-a", "safety", "  ", NOW)
        with self.assertRaises(ValueError):
            mem.pin_fact("c1", "guest-a", "safety", "あ" * 501, NOW)
        # 文字予算超過は既存を追い出さず登録拒否で閉じる
        with self.assertRaises(ValueError):
            mem.pin_fact("c1", "guest-b", "promise", "あ" * 40, NOW)
        self.assertEqual(len(mem.pinned_facts_for("c1")), 1)


if __name__ == "__main__":
    unittest.main()
