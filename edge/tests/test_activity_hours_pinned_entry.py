"""活動間隔の実測供給とpinned確認質問レーン入口配線のテスト。

レーンC第236波: (1) adapterが前回活動（人間の発言・自分の配送）
からの間隔を hours_since_activity としてCoreへ供給する。
(2) 入口（tools.run_service）が発言を機械判定キューへ積み、
確認質問の提示・定型回答の確定までを常駐ワーカーで回す。
実Discord・実Core接続は行わない（Core宛先は閉じたloopbackポート）。
"""
import hashlib
import tempfile
import unittest
from dataclasses import replace

from edge.candidate import CandidateExtractor
from edge.consent import ConsentStore
from edge.egress import Egress
from edge.guard import Guard
from edge.memory import MemoryStore
from integration.adapter import IntegrationAdapter
from shared.signing import derive_public_key, encode_key, sign_payload
from shared.wire import Action, WireInstruction
from tools.run_service import build_edge_service

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_700_000_000.0
TENANT = "tenant-a"


class CapturingCore:
    def __init__(self):
        self.signals = []

    def handle_decide(self, *, request_id, destination, signals,
                      now=None, delivery_action="post", **_kwargs):
        self.signals.append(signals)
        unsigned = WireInstruction(
            tenant_id=TENANT, request_id=request_id, action=Action.SPEAK,
            destination=destination, text="応答です",
            expires_at=(now or NOW) + 600, signature="", model="haiku",
            estimated_yen=0.001, instruction_id=request_id,
            idempotency_key=request_id, delivery_action=delivery_action)
        return replace(unsigned, signature=sign_payload(
            unsigned.payload(), PRIVATE_KEY))


def mention(event_id, at):
    return {"event_id": event_id, "channel_id": "c1", "author_id": "u1",
            "text": "質問です", "created_at": at, "mentions_self": True}


class TestHoursSinceActivitySupply(unittest.TestCase):
    def make_adapter(self):
        core = CapturingCore()
        adapter = IntegrationAdapter(
            extractor=CandidateExtractor({"c1"}, self_author_id="self"),
            memory=MemoryStore(), consent=ConsentStore(),
            guard=Guard({"c1"}, max_posts_per_hour=30, max_consecutive=2),
            egress=Egress(PUBLIC_KEY), core=core,
            verify_public_key=PUBLIC_KEY, tenant_id=TENANT, token="t")
        return adapter, core

    def test_gap_measured_from_previous_activity(self):
        adapter, core = self.make_adapter()
        adapter.process_event(mention("m1", NOW), NOW)
        # 6時間の空白後の発言: 間隔がそのまま供給される。
        adapter.process_event(mention("m2", NOW + 6 * 3600),
                              NOW + 6 * 3600)
        # 直後の発言: 間隔はほぼ0に戻る（同じ空白を二重計上しない）。
        adapter.process_event(mention("m3", NOW + 6 * 3600 + 60),
                              NOW + 6 * 3600 + 60)
        hours = [s.hours_since_activity for s in core.signals]
        self.assertEqual(hours[0], 0.0)  # 初回は捏造しない
        self.assertAlmostEqual(hours[1], 6.0, places=3)
        self.assertLess(hours[2], 0.1)


ENV = {"AI_RESIDENT_TENANT_TOKEN": "test-tenant-token-value",
       "AI_RESIDENT_VERIFY_PUBLIC_KEY": encode_key(PUBLIC_KEY)}


def make_config(workdir):
    return {"tenant_id": "tenant-entry-test", "edge": {
        "db_path": f"{workdir}/edge.db",
        "consent_role_id": "000000000000000001",
        "tenant_token": "env:AI_RESIDENT_TENANT_TOKEN",
        "verify_public_key": "env:AI_RESIDENT_VERIFY_PUBLIC_KEY",
        "channels": [{"channel_id": "c1", "kind": "text", "purpose": "general"}],
        "core_connection": {"host": "127.0.0.1", "port": 9},
        "egress": {"mode": "mock"},
        "worker": {"pending_interval_seconds": 0.5,
                   "heartbeat_interval_seconds": 0.5,
                   "tick_seconds": 0.1},
    }}


class TestPinnedEntryWiring(unittest.TestCase):
    def test_message_queue_propose_and_answer_confirm(self):
        with tempfile.TemporaryDirectory() as tmp:
            logs = []
            service = build_edge_service(
                make_config(tmp), environ=ENV, log=logs.append)
            try:
                self.assertTrue(hasattr(service, "pinned_lane"))
                event = {"event_id": "p1", "channel_id": "c1",
                         "author_id": "guest-a",
                         "text": "喘息の持病があります",
                         "created_at": NOW}
                service._route_event(event, now=NOW)
                # 同一event_idの再配送は二重に提案しない。
                service._route_event(event, now=NOW)
                self.assertEqual(service.status()["pinned"]["queue"], 1)
                # Core到達不可でも候補は確認待ちとして残る。
                service._pinned_tick(NOW)
                pending = service.pinned_registry \
                    .pending_candidates_for_subject("guest-a", NOW)
                self.assertEqual(len(pending), 1)
                # 定型回答で本人が確定でき、固定事実として登録される。
                service._route_event(
                    {"event_id": "p2", "channel_id": "c1",
                     "author_id": "guest-a", "text": "登録してよい",
                     "created_at": NOW + 60}, now=NOW + 60)
                service._pinned_tick(NOW + 60)
                self.assertEqual(
                    service.pinned_registry
                    .pending_candidates_for_subject("guest-a", NOW + 60),
                    ())
                self.assertEqual(
                    len(service.memory.pinned_facts_for(
                        "c1", now=NOW + 60)), 1)
                self.assertEqual(
                    service.status()["pinned"]["confirmed"], 1)
                # 本文はログへ出ない。
                self.assertNotIn("喘息", str(logs))
            finally:
                service.stop()


if __name__ == "__main__":
    unittest.main()
