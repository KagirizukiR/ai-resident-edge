"""第三者申告入口と複数確認待ちのreply_to照合の回帰テスト。

レーンC第238波: (1) 他人へのメンション1人の発言を第三者申告として
投入し、確認質問を本人DMへ提示、確定は本人の定型回答だけ。
(2) 複数確認待ちでは定型回答のreply_to（提示メッセージID）で一意
照合し、reply_toなし（複数時）・不一致・他人の回答・自由文では
確定しない。実Discord・実Core接続は行わない（機械署名は偽Coreが
定型文へだけ署名し、egress送信先はID採番モック）。
"""
import asyncio
import hashlib
import tempfile
import unittest
from dataclasses import replace
from types import SimpleNamespace

from edge.contracts import Instruction
from edge.discord_adapter import (DiscordSendRequest,
                                  normalize_gateway_event)
from edge.discord_live import DiscordLiveTransport, normalize_message
from edge.egress import Egress
from edge.guard import Guard
from edge.memory import MemoryStore
from edge.pinned_classifier import Classification
from edge.pinned_delivery import DAY, ConfirmationDeliveryLane
from edge.pinned_registration import PinnedFactRegistry
import edge.pinned_registration as registration_module
from integration.pinned_lane import PinnedConfirmationLane
from shared.signing import derive_public_key, encode_key, sign_payload
from shared.wire import Action, WireInstruction, is_confirmation_prompt
from tools.run_service import build_edge_service

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_800_000_000.0
TENANT = "tenant-a"
SUBJECT = "111111111111111111"
PROPOSER = "222222222222222222"
OTHER = "333333333333333333"
SELF = "999999999999999999"


class FakeMechanicalCore:
    """定型確認質問へだけ機械署名する偽Core（自由文は拒否）。"""

    def handle_mechanical_confirmation(self, *, tenant_id, token,
                                       request_id, destination, text,
                                       now=None):
        if not is_confirmation_prompt(text):
            raise ValueError("free text is not signed")
        unsigned = WireInstruction(
            tenant_id=tenant_id, request_id=request_id,
            action=Action.SPEAK, destination=destination, text=text,
            expires_at=(now or NOW) + 600, signature="",
            model="mechanical", estimated_yen=0.0,
            instruction_id=request_id, idempotency_key=request_id,
            delivery_action="post")
        return replace(unsigned, signature=sign_payload(
            unsigned.payload(), PRIVATE_KEY))


def make_lane():
    memory = MemoryStore()
    registry = PinnedFactRegistry(memory)
    delivery = ConfirmationDeliveryLane()
    sent = []

    def sender(instruction):
        sent.append(instruction)
        return f"msg-{len(sent)}"

    egress = Egress(PUBLIC_KEY, sender=sender)
    acks = []
    lane = PinnedConfirmationLane(
        registry=registry, delivery=delivery,
        core=FakeMechanicalCore(), egress=egress,
        guard=Guard({"c1"}), verify_public_key=PUBLIC_KEY,
        tenant_id=TENANT, token="test-token",
        ack_sink=lambda *args: acks.append(args),
        self_author_id=SELF)
    return lane, registry, delivery, memory, sent, acks


class ThirdPartyIntakeTests(unittest.TestCase):
    def test_mention_third_party_dm_prompt_subject_only_confirm(self):
        lane, registry, delivery, memory, sent, acks = make_lane()
        out = lane.handle_message(
            "c1", PROPOSER, f"<@{SUBJECT}>さんは卵のアレルギーです", NOW)
        self.assertEqual(out["decision"], "confirm")
        self.assertEqual(out["subject_id"], SUBJECT)
        self.assertEqual(out["delivery"]["outcome"], "delivered")
        # 確認質問は本人DMだけへ提示され、まだ登録されていない。
        self.assertEqual([i.channel_id for i in sent],
                         [f"dm:{SUBJECT}"])
        self.assertEqual(memory.pinned_facts_for("c1", now=NOW), ())
        presentation = delivery.presentations_of(out["candidate_id"])
        self.assertEqual(presentation, ("msg-1",))
        # 申告者の定型回答（提示への返信でも）では確定しない。
        out2 = lane.handle_message("c1", PROPOSER, "登録してよい",
                                   NOW + 10, reply_to="msg-1")
        self.assertEqual(out2["decision"], "reply_to_unmatched")
        # 他人の定型回答でも確定しない。
        out2 = lane.handle_message("c1", OTHER, "登録してよい",
                                   NOW + 20, reply_to="msg-1")
        self.assertEqual(out2["decision"], "reply_to_unmatched")
        # 本人の自由文では確定しない。
        out2 = lane.handle_message(f"dm:{SUBJECT}", SUBJECT,
                                   "登録してよいです", NOW + 30,
                                   reply_to="msg-1")
        self.assertNotEqual(out2["decision"], "confirmed")
        self.assertEqual(
            len(registry.pending_candidates_for_subject(SUBJECT, NOW)),
            1)
        # 本人の定型回答（提示への返信）でだけ確定する。
        out2 = lane.handle_message(f"dm:{SUBJECT}", SUBJECT,
                                   "登録してよい", NOW + 40,
                                   reply_to="msg-1")
        self.assertEqual(out2["decision"], "confirmed")
        self.assertEqual(out2["matched_by"], "reply_to")
        self.assertEqual(len(memory.pinned_facts_for("c1", now=NOW)), 1)
        # 提示のackと、確定直後の照合報告ack（probe_matched）が
        # 預け済み（滞留なしの材料）。
        self.assertEqual(len(acks), 2)
        self.assertTrue(all(a[1] for a in acks))
        self.assertEqual(
            [a[2] for a in acks], ["delivered", "probe_matched"])
        self.assertEqual(
            acks[1][0], f"pinned-confirm-{out['candidate_id']}")

    def test_mention_ids_and_ambiguous_and_unidentified_subject(self):
        lane, registry, delivery, memory, sent, _ = make_lane()
        # mention_ids（Gateway正規化形）でも主体を特定できる。
        out = lane.handle_message(
            "c1", PROPOSER, "対象者は喘息の持病があります", NOW,
            mention_ids=[SUBJECT])
        self.assertEqual(out["decision"], "confirm")
        self.assertEqual(sent[0].channel_id, f"dm:{SUBJECT}")
        # 他人2人へのメンションは主体が一意でないため投入しない。
        out = lane.handle_message(
            "c1", PROPOSER,
            f"<@{SUBJECT}>さんと<@{OTHER}>さんは卵のアレルギーです",
            NOW + 10)
        self.assertEqual((out["decision"], out["reason"]),
                         ("reject", "ambiguous_subject"))
        # 主体未特定の第三者表現は発言者へ誤帰属させない。
        out = lane.handle_message("c1", PROPOSER,
                                  "彼は卵のアレルギーです", NOW + 20)
        self.assertEqual((out["decision"], out["reason"]),
                         ("reject", "subject_unidentified"))
        self.assertEqual(
            registry.pending_candidates_for_subject(PROPOSER, NOW), ())
        # Botへのメンション＋本人申告は本人申告として扱う。
        out = lane.handle_message(
            "c1", SUBJECT, f"<@{SELF}> 喘息の持病があります", NOW + 30,
            mention_ids=[SELF])
        self.assertEqual(out["decision"], "confirm")
        self.assertEqual(
            len(registry.pending_candidates_for_subject(SUBJECT, NOW)),
            2)

    def test_impersonation_mention_plus_answer_text_never_confirms(self):
        lane, registry, delivery, memory, sent, _ = make_lane()
        out = lane.handle_message(
            "c1", PROPOSER, f"<@{SUBJECT}>さんは卵のアレルギーです", NOW)
        self.assertEqual(out["decision"], "confirm")
        # 本人を名乗る自由文・メンション付き定型文では確定しない。
        for text in (f"私は<@{SUBJECT}>です。登録してよい",
                     f"<@{SUBJECT}> 登録してよい"):
            out2 = lane.handle_message("c1", PROPOSER, text, NOW + 10,
                                       reply_to="msg-1")
            self.assertNotEqual(out2["decision"], "confirmed")
        self.assertEqual(memory.pinned_facts_for("c1", now=NOW), ())
        self.assertEqual(
            len(registry.pending_candidates_for_subject(SUBJECT, NOW)),
            1)

    def test_registry_downgrades_third_party_auto_to_confirm(self):
        # 判定器が将来autoを返しても、第三者申告は確認待ちへ倒れる
        # 構造的防御（判定器の変更に依存しない）。
        memory = MemoryStore()
        registry = PinnedFactRegistry(memory)
        original = registration_module.classify
        registration_module.classify = lambda text, actor_role="self": \
            Classification("safety", "auto", ("signal:safety",), ())
        try:
            out = registry.propose("c1", PROPOSER, SUBJECT,
                                   "卵のアレルギーです", NOW)
        finally:
            registration_module.classify = original
        self.assertEqual(out["decision"], "confirm")
        self.assertIn("third_party_needs_subject_confirmation",
                      out["reasons"])
        self.assertEqual(memory.pinned_facts_for("c1", now=NOW), ())


class ReplyToMatchingTests(unittest.TestCase):
    def propose_two(self, lane):
        first = lane.handle_message(
            "c1", PROPOSER, f"<@{SUBJECT}>さんは卵のアレルギーです", NOW)
        second = lane.handle_message(
            "c1", PROPOSER, f"<@{SUBJECT}>さんは喘息の持病があります",
            NOW + 10)
        return first, second

    def test_multiple_pending_reply_to_selects_exact_candidate(self):
        lane, registry, delivery, memory, sent, acks = make_lane()
        first, second = self.propose_two(lane)
        self.assertEqual(delivery.presentations_of(first["candidate_id"]),
                         ("msg-1",))
        self.assertEqual(
            delivery.presentations_of(second["candidate_id"]), ("msg-2",))
        # reply_toなし・複数待ち: 最古一致で誤確定しない。
        out = lane.handle_message(f"dm:{SUBJECT}", SUBJECT,
                                  "登録してよい", NOW + 20)
        self.assertEqual(out["decision"],
                         "ambiguous_pending_reply_required")
        self.assertEqual(out["pending_count"], 2)
        # 不一致reply_to: 何も確定しない。
        out = lane.handle_message(f"dm:{SUBJECT}", SUBJECT,
                                  "登録してよい", NOW + 30,
                                  reply_to="msg-unknown")
        self.assertEqual(out["decision"], "reply_to_unmatched")
        # 種別不一致（解除回答を登録候補へ）: 確定しない。
        out = lane.handle_message(f"dm:{SUBJECT}", SUBJECT,
                                  "解除してよい", NOW + 40,
                                  reply_to="msg-2")
        self.assertEqual(out["decision"], "reply_to_unmatched")
        self.assertEqual(
            len(registry.pending_candidates_for_subject(SUBJECT, NOW)),
            2)
        # 2件目の提示への返信で2件目だけが確定する。
        out = lane.handle_message(f"dm:{SUBJECT}", SUBJECT,
                                  "登録してよい", NOW + 50,
                                  reply_to="msg-2")
        self.assertEqual(out["decision"], "confirmed")
        self.assertEqual(out["candidate_id"], second["candidate_id"])
        pending = registry.pending_candidates_for_subject(SUBJECT, NOW)
        self.assertEqual([c["id"] for c in pending],
                         [first["candidate_id"]])
        self.assertEqual(len(memory.pinned_facts_for("c1", now=NOW)), 1)
        # 残り1件ならreply_toなしでもその1件だけを確定する。
        out = lane.handle_message(f"dm:{SUBJECT}", SUBJECT,
                                  "登録してよい", NOW + 60)
        self.assertEqual(out["decision"], "confirmed")
        self.assertEqual(out["matched_by"], "single_pending")
        self.assertEqual(len(memory.pinned_facts_for("c1", now=NOW)), 2)
        # 提示2件分のackと確定2件分の照合報告ackが預けられている。
        self.assertEqual(len(acks), 4)
        self.assertTrue(all(a[1] for a in acks))
        self.assertEqual(
            sorted(a[2] for a in acks),
            ["delivered", "delivered", "probe_matched", "probe_matched"])

    def test_reply_to_old_presentation_after_representation(self):
        lane, registry, delivery, memory, sent, _ = make_lane()
        first, second = self.propose_two(lane)
        # 1日後の再提示で新しい提示IDが同じ候補へ紐付く。
        presented = lane.tick(NOW + DAY + 10)
        self.assertEqual(len(presented), 2)
        self.assertEqual(delivery.presentations_of(first["candidate_id"]),
                         ("msg-1", "msg-3"))
        # 古い提示への返信でも正しい候補だけが確定する。
        out = lane.handle_message(f"dm:{SUBJECT}", SUBJECT,
                                  "登録してよい", NOW + DAY + 70,
                                  reply_to="msg-1")
        self.assertEqual(out["decision"], "confirmed")
        self.assertEqual(out["candidate_id"], first["candidate_id"])
        pending = registry.pending_candidates_for_subject(
            SUBJECT, NOW + DAY)
        self.assertEqual([c["id"] for c in pending],
                         [second["candidate_id"]])


class TransportAndEgressIdTests(unittest.TestCase):
    def test_normalize_carries_mention_ids_and_dm_flag(self):
        message = SimpleNamespace(
            id=111,
            channel=SimpleNamespace(id=222, type=SimpleNamespace(
                name="private"), guild=None),
            author=SimpleNamespace(id=int(PROPOSER), bot=False),
            content="申告", created_at=NOW,
            mentions=[SimpleNamespace(id=int(SUBJECT))],
            reference=SimpleNamespace(resolved=SimpleNamespace(
                id=100, author=SimpleNamespace(id=int(SELF)))))
        event = normalize_message(message, self_author_id=SELF)
        self.assertEqual(event["mention_ids"], [SUBJECT])
        self.assertTrue(event["is_dm"])
        self.assertEqual(event["reply_to"], "100")
        raw = {"id": "1", "channel_id": "c1", "author": {"id": PROPOSER},
               "content": "申告", "timestamp_epoch": NOW,
               "mentions": [{"id": SUBJECT}],
               "referenced_message": {"id": "100"}}
        event = normalize_gateway_event(raw, self_author_id=SELF)
        self.assertEqual(event["mention_ids"], [SUBJECT])
        self.assertFalse(event["is_dm"])

    def test_dm_destination_resolves_to_user_dm_channel(self):
        sent = []

        class FakeDMChannel:
            id = 777

            async def send(self, content, **kwargs):
                sent.append((content, kwargs))
                return SimpleNamespace(id=888)

        class FakeUser:
            async def create_dm(self):
                return FakeDMChannel()

        async def fetch_user(user_id):
            self.assertEqual(user_id, int(SUBJECT))
            return FakeUser()

        client = SimpleNamespace(get_user=lambda uid: None,
                                 fetch_user=fetch_user)
        transport = DiscordLiveTransport(lambda: client, lambda: None)
        result = asyncio.run(transport.send_message_async(
            DiscordSendRequest(channel_id=f"dm:{SUBJECT}",
                               content="確認質問")))
        self.assertEqual(result.message_id, "888")
        self.assertEqual(result.channel_id, "777")
        self.assertEqual(sent[0][0], "確認質問")

    def test_egress_message_id_persists_and_duplicate_returns_it(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = f"{tmp}/edge.db"
            # 署名付きInstructionを本物で作る。
            unsigned = Instruction(
                instruction_id="i1", idempotency_key="k1", action="post",
                channel_id="c1", text="提示", expires_at=NOW + 600,
                tenant_id=TENANT, core_action="speak",
                model="mechanical")
            signed = replace(unsigned, signature=sign_payload(
                unsigned.payload(), PRIVATE_KEY))
            egress = Egress(PUBLIC_KEY, sender=lambda i: "msg-42",
                            db_path=db)
            ack = egress.deliver(signed, NOW)
            self.assertEqual((ack.status, ack.message_id),
                             ("delivered", "msg-42"))
            egress.close()
            # 再起動後も冪等duplicateが同じ提示IDを返す。
            egress2 = Egress(PUBLIC_KEY, sender=lambda i: "msg-other",
                             db_path=db)
            ack2 = egress2.deliver(signed, NOW + 10)
            self.assertEqual((ack2.status, ack2.message_id),
                             ("duplicate", "msg-42"))
            egress2.close()


class EntryWiringTests(unittest.TestCase):
    def test_third_party_event_and_dm_answer_through_entry(self):
        env = {"AI_RESIDENT_TENANT_TOKEN": "test-tenant-token-value",
               "AI_RESIDENT_VERIFY_PUBLIC_KEY": encode_key(PUBLIC_KEY)}
        with tempfile.TemporaryDirectory() as tmp:
            config = {"tenant_id": "tenant-entry-test", "edge": {
                "db_path": f"{tmp}/edge.db",
                "consent_role_id": "000000000000000001",
                "self_author_id": SELF,
                "tenant_token": "env:AI_RESIDENT_TENANT_TOKEN",
                "verify_public_key": "env:AI_RESIDENT_VERIFY_PUBLIC_KEY",
                "channels": [{"channel_id": "c1", "kind": "text", "purpose": "general"}],
                "core_connection": {"host": "127.0.0.1", "port": 9},
                "egress": {"mode": "mock"},
                "worker": {"pending_interval_seconds": 0.5,
                           "heartbeat_interval_seconds": 0.5,
                           "tick_seconds": 0.1},
            }}
            logs = []
            service = build_edge_service(config, environ=env,
                                         log=logs.append)
            try:
                service._route_event(
                    {"event_id": "t1", "channel_id": "c1",
                     "author_id": PROPOSER,
                     "text": f"<@{SUBJECT}>さんは卵のアレルギーです",
                     "created_at": NOW, "mention_ids": [SUBJECT]},
                    now=NOW)
                service._pinned_tick(NOW)
                pending = service.pinned_registry \
                    .pending_candidates_for_subject(SUBJECT, NOW)
                self.assertEqual(len(pending), 1)
                self.assertEqual(pending[0]["proposer_id"], PROPOSER)
                # 申告者の定型回答では確定しない。
                service._route_event(
                    {"event_id": "t2", "channel_id": "c1",
                     "author_id": PROPOSER, "text": "登録してよい",
                     "created_at": NOW + 10}, now=NOW + 10)
                service._pinned_tick(NOW + 10)
                self.assertEqual(
                    len(service.pinned_registry
                        .pending_candidates_for_subject(SUBJECT, NOW)),
                    1)
                # 本人DMからの定型回答で確定する（候補1件）。
                service._route_event(
                    {"event_id": "t3", "channel_id": "dm-channel-1",
                     "author_id": SUBJECT, "text": "登録してよい",
                     "created_at": NOW + 20, "is_dm": True},
                    now=NOW + 20)
                service._pinned_tick(NOW + 20)
                self.assertEqual(
                    service.pinned_registry
                    .pending_candidates_for_subject(SUBJECT, NOW + 20),
                    ())
                self.assertEqual(
                    len(service.memory.pinned_facts_for(
                        "c1", now=NOW + 20)), 1)
                self.assertNotIn("卵", str(logs))
            finally:
                service.stop()


if __name__ == "__main__":
    unittest.main()
