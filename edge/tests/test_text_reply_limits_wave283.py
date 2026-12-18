"""text応答・返信・上限付き投稿の合成1周（レーンC第283波）。

ざつだん検証チャンネル 1583235196298465300 を想定し、Gateway
イベント正規化（edge.discord_adapter.normalize_gateway_event）
→候補抽出（edge.candidate）→guard事前判定→生成mock（Core役、
沈黙一次判定の契約: 宛先ありはspeak・通常発言は重要度0.1で
low_importance沈黙）→署名検証・guard再検証→単一egress→
MockDiscordTransport、までを既存経路で閉じる。

実測対象: mention応答 / reply返信 / 通常発言沈黙 / 連続投稿上限
（宛先なし自走は止まり宛先ありは対象外）/ 頻度上限（宛先ありも
止まり、生成前に閉じる）/ kill switch停止（生成前・生成後とも）。
実Discord接続・トークン・Groq実呼出は使わない。生成はmock、
送信先はモックtransportのみ。
"""
import hashlib
import unittest
from dataclasses import replace

from edge.candidate import CandidateExtractor
from edge.consent import ConsentStore
from edge.discord_adapter import (MockDiscordTransport, make_sender,
                                  normalize_gateway_event)
from edge.egress import Egress
from edge.guard import Guard
from edge.memory import MemoryStore
from integration.adapter import IntegrationAdapter
from shared.signing import derive_public_key, sign_payload
from shared.wire import Action, WireInstruction

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_700_000_000.0
CHANNEL = "1583235196298465300"  # ざつだん検証
SELF_ID = "self-bot-synthetic"
USER = "user-synthetic-1"
TENANT = "tenant-synthetic"


class MockCore:
    """生成mock。Core沈黙一次判定の契約だけを写す。

    宛先あり（mentioned/is_reply）はspeak/addressed、通常発言は
    候補優先度10→重要度0.1でsilence/low_importance。
    autonomous=True の時だけ通常発言へ自走speakする（連続上限の
    実測用）。署名はテスト専用鍵で付け、Edgeは公開鍵で検証する。
    """

    def __init__(self, *, autonomous=False):
        self.autonomous = autonomous
        self.calls = []

    def handle_decide(self, *, request_id, signals, destination,
                      now=None, reply_to=None,
                      delivery_action="post", **_kwargs):
        self.calls.append({
            "request_id": request_id, "mentioned": signals.mentioned,
            "is_reply": signals.is_reply,
            "importance": signals.importance,
            "delivery_action": delivery_action, "reply_to": reply_to})
        at = NOW if now is None else now
        addressed = signals.mentioned or signals.is_reply
        if addressed or self.autonomous:
            action, reason = Action.SPEAK, (
                "addressed" if addressed else "autonomous_drive")
            text = f"mock応答:{request_id}"
            deliver = delivery_action
        else:
            action, reason = Action.SILENCE, "low_importance"
            text, deliver = "", "silence"
        unsigned = WireInstruction(
            tenant_id=TENANT, request_id=request_id, action=action,
            destination=destination, text=text, expires_at=at + 600,
            signature="", model="mock", estimated_yen=0.0,
            instruction_id=request_id, idempotency_key=request_id,
            delivery_action=deliver, reply_to=reply_to,
            decision_reason=reason)
        return replace(unsigned, signature=sign_payload(
            unsigned.payload(), PRIVATE_KEY))


def make_adapter(*, max_per_hour=20, max_consecutive=2,
                 autonomous=False):
    transport = MockDiscordTransport()
    guard = Guard({CHANNEL}, max_posts_per_hour=max_per_hour,
                  max_consecutive=max_consecutive)
    core = MockCore(autonomous=autonomous)
    acks = []
    adapter = IntegrationAdapter(
        extractor=CandidateExtractor({CHANNEL}, self_author_id=SELF_ID),
        memory=MemoryStore(), consent=ConsentStore(), guard=guard,
        egress=Egress(PUBLIC_KEY, sender=make_sender(transport)),
        core=core, verify_public_key=PUBLIC_KEY, tenant_id=TENANT,
        token="synthetic", self_author_id=SELF_ID,
        ack_sink=lambda *args: acks.append(args))
    return adapter, guard, core, transport, acks


def raw_event(event_id, **over):
    raw = {"id": event_id, "channel_id": CHANNEL,
           "author": {"id": USER, "bot": False},
           "content": "合成テキストです", "timestamp_epoch": NOW}
    raw.update(over)
    return normalize_gateway_event(raw, self_author_id=SELF_ID)


def mention(event_id):
    return raw_event(event_id, mentions=[{"id": SELF_ID}])


def reply(event_id, referenced_id="msg-self-1"):
    return raw_event(event_id, referenced_message={
        "id": referenced_id, "author": {"id": SELF_ID}})


class TestTextReplyLoop283(unittest.TestCase):
    def test_mention_response_delivered(self):
        adapter, guard, core, transport, acks = make_adapter()
        result = adapter.process_event(mention("m1"), NOW)
        self.assertEqual(result.status, "delivered", result)
        self.assertEqual(result.candidate_kind, "mention")
        self.assertEqual(result.reason, "addressed")
        self.assertEqual(len(core.calls), 1)
        self.assertTrue(core.calls[0]["mentioned"])
        self.assertEqual(len(transport.requests), 1)
        req = transport.requests[0]
        self.assertEqual(req.channel_id, CHANNEL)
        self.assertEqual(req.content, "mock応答:m1")
        self.assertIsNone(req.reply_to_message_id)
        # 生成文のメンション通知は既定で全抑制。
        self.assertEqual(req.mention_policy.payload()["parse"], [])
        self.assertEqual(acks, [("m1", True, "delivered", 1, NOW)])
        self.assertEqual(guard.consecutive_snapshot(), {CHANNEL: 1})
        self.assertEqual(guard.post_times_snapshot(), {CHANNEL: [NOW]})

    def test_reply_response_is_reply_to_referenced(self):
        adapter, guard, core, transport, acks = make_adapter()
        result = adapter.process_event(reply("r1"), NOW)
        self.assertEqual(result.status, "delivered", result)
        self.assertEqual(result.candidate_kind, "reply")
        self.assertTrue(core.calls[0]["is_reply"])
        self.assertEqual(core.calls[0]["delivery_action"], "reply")
        self.assertEqual(len(transport.requests), 1)
        req = transport.requests[0]
        self.assertEqual(req.channel_id, CHANNEL)
        self.assertEqual(req.reply_to_message_id, "msg-self-1")
        self.assertEqual(req.content, "mock応答:r1")

    def test_normal_message_silence_no_post(self):
        adapter, guard, core, transport, acks = make_adapter()
        result = adapter.process_event(raw_event("n1"), NOW)
        self.assertEqual(result.status, "silence", result)
        self.assertEqual(result.candidate_kind, "message")
        self.assertEqual(result.reason, "low_importance")
        self.assertEqual(result.ack.detail, "silence_no_post")
        self.assertEqual(transport.requests, [])
        # 沈黙は頻度・連続のどちらにも数えない。
        self.assertEqual(guard.post_times_snapshot(), {})
        self.assertEqual(guard.consecutive_snapshot(), {CHANNEL: 0})
        # 同じイベントの再配送は候補にならず生成も走らない。
        again = adapter.process_event(raw_event("n1"), NOW)
        self.assertEqual(again.status, "ignored")
        self.assertEqual(len(core.calls), 1)
        self.assertEqual(transport.requests, [])

    def test_consecutive_limit_blocks_autonomous_not_addressed(self):
        adapter, guard, core, transport, acks = make_adapter(
            max_per_hour=30, max_consecutive=2, autonomous=True)
        # 検知が生成・配送より先行する形（バースト）で用意する。
        prepared = [adapter.prepare(raw_event(f"a{i}"), NOW)
                    for i in range(3)]
        prepared.append(adapter.prepare(mention("m9"), NOW))
        results = [adapter.decide_and_deliver(p, NOW)
                   for p in prepared]
        self.assertEqual([r.status for r in results],
                         ["delivered", "delivered", "rejected",
                          "delivered"])
        self.assertEqual(results[2].reason, "consecutive_limit")
        # 宛先ありmentionは連続上限の対象外で配送される。
        self.assertEqual(results[3].candidate_kind, "mention")
        self.assertEqual(len(transport.requests), 3)
        self.assertIn(("a2", False, "rejected:consecutive_limit", 0, NOW),
                      acks)

    def test_frequency_limit_blocks_addressed_before_generation(self):
        adapter, guard, core, transport, acks = make_adapter(
            max_per_hour=3, max_consecutive=10)
        results = [adapter.process_event(mention(f"f{i}"), NOW)
                   for i in range(4)]
        self.assertEqual([r.status for r in results],
                         ["delivered"] * 3 + ["rejected"])
        self.assertEqual(results[3].reason, "frequency_limit")
        # 上限判定は生成前: 4件目は生成mockを呼ばない。
        self.assertEqual(len(core.calls), 3)
        self.assertEqual(len(transport.requests), 3)
        # 1時間窓が過ぎれば再び応答できる。
        later = adapter.process_event(mention("f9"), NOW + 3601)
        self.assertEqual(later.status, "delivered", later)
        self.assertEqual(len(transport.requests), 4)

    def test_kill_switch_stops_before_generation(self):
        adapter, guard, core, transport, acks = make_adapter()
        guard.set_kill_switch(True)
        result = adapter.process_event(mention("k1"), NOW)
        self.assertEqual(result.status, "rejected", result)
        self.assertEqual(result.reason, "kill_switch")
        self.assertEqual(core.calls, [])
        self.assertEqual(transport.requests, [])
        guard.set_kill_switch(False)
        resumed = adapter.process_event(mention("k2"), NOW)
        self.assertEqual(resumed.status, "delivered", resumed)
        self.assertEqual(len(transport.requests), 1)

    def test_kill_switch_stops_after_generation(self):
        adapter, guard, core, transport, acks = make_adapter()
        prepared = adapter.prepare(mention("k3"), NOW)
        instruction = adapter.request_core(prepared, NOW)
        guard.set_kill_switch(True)
        result = adapter.deliver(prepared, instruction, NOW)
        self.assertEqual(result.status, "rejected", result)
        self.assertEqual(result.reason, "kill_switch")
        self.assertEqual(transport.requests, [])
        self.assertEqual(acks,
                         [("k3", False, "rejected:kill_switch", 0, NOW)])


if __name__ == "__main__":
    unittest.main()
