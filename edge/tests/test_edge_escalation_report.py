"""Edge側事象escalation報告のテスト（レーンA第273波）。

状態遷移だけをack outboxへ預ける重複排除、列挙外kind・理由の
拒否、adapterのcore_unavailable・固定事実予算超過、
PendingWorkerのdead letter滞留・解消観測を検証する。
合成データのみ。実接続なし。
"""
import hashlib
import unittest

from edge.candidate import CandidateExtractor
from edge.consent import ConsentStore
from edge.egress import Egress
from edge.guard import Guard
from edge.memory import MemoryStore
from integration.adapter import IntegrationAdapter
from integration.worker import (AckOutbox, EdgeEscalationReporter,
                                PendingWorker)
from client.ack import MockAckTransport
from shared.signing import derive_public_key
from shared.wire import PinnedFactsBudgetExceededError

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_800_000_000.0


def queued_reports(outbox):
    transport = MockAckTransport()
    outbox.flush(transport, NOW + 100000)
    return [(p["request_id"], p["status"], p.get("metadata"))
            for p in transport.sent]


class TestReporter(unittest.TestCase):
    def test_transition_only_and_vocabulary_enforced(self):
        outbox = AckOutbox()
        reporter = EdgeEscalationReporter(
            outbox.enqueue_edge_escalation)
        self.assertTrue(reporter.observe(
            "gateway_disconnected", True, "gateway_disconnected",
            NOW))
        # 継続中の再観測は報告しない。
        self.assertFalse(reporter.observe(
            "gateway_disconnected", True, "gateway_heartbeat_stale",
            NOW + 60))
        self.assertTrue(reporter.observe(
            "gateway_disconnected", False, "recovered", NOW + 120))
        # 未発生の解消は報告しない。
        self.assertFalse(reporter.observe(
            "gateway_disconnected", False, "recovered", NOW + 180))
        # 列挙外kind・kind不一致の理由は預けず失敗件数へ。
        self.assertFalse(reporter.observe(
            "unknown_kind", True, "gateway_disconnected", NOW))
        self.assertFalse(reporter.observe(
            "gateway_disconnected", True, "core_unavailable", NOW))
        self.assertEqual(reporter.report_failures, 2)
        reports = queued_reports(outbox)
        self.assertEqual(len(reports), 2)
        self.assertTrue(all(
            status == "edge_escalation"
            for _rid, status, _meta in reports))
        self.assertEqual(
            [(m["kind"], m["state"], m["reason_code"], m["event_at"])
             for _rid, _s, m in reports],
            [("gateway_disconnected", "active",
              "gateway_disconnected", NOW),
             ("gateway_disconnected", "resolved", "recovered",
              NOW + 120)])
        # metadataは4字段だけ（本文・件数・宛先なし）。
        self.assertTrue(all(
            set(m) == {"kind", "state", "reason_code", "event_at"}
            for _rid, _s, m in reports))

    def test_sink_failure_counted_and_state_not_advanced(self):
        def bad_sink(*_args):
            raise RuntimeError("synthetic")
        reporter = EdgeEscalationReporter(bad_sink)
        self.assertFalse(reporter.observe(
            "core_unavailable", True, "core_unavailable", NOW))
        self.assertEqual(reporter.report_failures, 1)
        self.assertEqual(reporter.active_kinds(), [])


def make_adapter(core, outbox, reporter, **over):
    parts = dict(
        extractor=CandidateExtractor({"c1"}, self_author_id="self"),
        memory=MemoryStore(), consent=ConsentStore(),
        guard=Guard({"c1"}), egress=Egress(PUBLIC_KEY), core=core,
        verify_public_key=PUBLIC_KEY, tenant_id="tenant-a",
        token="synthetic", ack_sink=outbox.enqueue,
        escalation_reporter=reporter)
    parts.update(over)
    return IntegrationAdapter(**parts), parts


def event(event_id="e1", at=NOW):
    return {"event_id": event_id, "channel_id": "c1",
            "author_id": "u1", "text": "合成イベント",
            "created_at": at, "mentions_self": True}


class TestAdapterAndWorkerObservation(unittest.TestCase):
    def test_core_unavailable_active_then_worker_resolves(self):
        outbox = AckOutbox()
        reporter = EdgeEscalationReporter(
            outbox.enqueue_edge_escalation)
        adapter, parts = make_adapter(None, outbox, reporter)
        result = adapter.process_event(event(), NOW)
        self.assertEqual(result.status, "core_unavailable")
        self.assertEqual(reporter.active_kinds(), ["core_unavailable"])
        # pendingが残る間は解消しない。ack到達実証で解消する。
        worker = PendingWorker(
            adapter, parts["egress"], outbox, MockAckTransport(),
            escalation_reporter=reporter)
        worker.run_once(NOW + 1)  # backoff期限前・pending残存
        self.assertEqual(reporter.active_kinds(), ["core_unavailable"])
        adapter._pending.clear()
        adapter._pending_ids.clear()
        outbox.enqueue("ack-1", True, "delivered", 1, NOW + 2)
        worker.run_once(NOW + 3)  # ack flush成功=到達実証
        self.assertEqual(reporter.active_kinds(), [])
        # active報告はworkerのack flushで送信済み、解消報告だけが
        # outboxに残る。預けた報告は合計3件（発生・解消＋第274波の
        # 起動後初回dead_letter_backlog照合resolved。滞留0のため
        # Core側ではduplicateとして捨てられる）。
        self.assertEqual(reporter.reports_enqueued, 3)
        kinds = [(m["kind"], m["state"])
                 for _r, _s, m in queued_reports(outbox)
                 if m]
        self.assertEqual(kinds, [("core_unavailable", "resolved")])

    def test_dead_letter_backlog_observed_by_worker(self):
        outbox = AckOutbox(max_attempts=1,
                           backoff_base_seconds=1.0)
        reporter = EdgeEscalationReporter(
            outbox.enqueue_edge_escalation)
        adapter, parts = make_adapter(None, outbox, reporter)
        outbox.enqueue("ack-dead", False, "dead_letter", 3, NOW)
        worker = PendingWorker(
            adapter, parts["egress"], outbox,
            MockAckTransport(fail_times=10),
            escalation_reporter=reporter)
        worker.run_once(NOW + 1)  # ackがdead letter化し滞留検知
        self.assertIn("dead_letter_backlog",
                      reporter.active_kinds())

    def test_pinned_budget_exceeded_active(self):
        class BudgetCore:
            def handle_decide(self, **_kwargs):
                raise PinnedFactsBudgetExceededError(
                    "synthetic", pinned_lines=3,
                    mandatory_tokens=100, budget_tokens=50)
        outbox = AckOutbox()
        reporter = EdgeEscalationReporter(
            outbox.enqueue_edge_escalation)
        adapter, _parts = make_adapter(BudgetCore(), outbox, reporter)
        result = adapter.process_event(event(), NOW)
        self.assertEqual(result.status, "rejected")
        self.assertEqual(result.reason,
                         "pinned_facts_budget_exceeded")
        self.assertEqual(reporter.active_kinds(),
                         ["pinned_budget_exceeded"])
        reports = [m for _r, _s, m in queued_reports(outbox) if m]
        self.assertEqual(
            [(m["kind"], m["reason_code"]) for m in reports],
            [("pinned_budget_exceeded",
              "pinned_facts_budget_exceeded")])


if __name__ == "__main__":
    unittest.main()
