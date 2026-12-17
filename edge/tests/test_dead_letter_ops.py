"""dead letter滞留の整理経路テスト（レーンA第274波）。

一覧（メタデータのみ）・再送（冪等キー維持・上限・間隔・
期限切れ拒否）・破棄（理由必須・本文消去・墓標）・監査・
dead_letter_backlog resolved接続・別プロセス整理の取り込みを
検証する。合成データのみ。実接続なし。
"""
import hashlib
import json
import sqlite3
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from client.ack import MockAckTransport
from edge.contracts import Instruction
from edge.egress import Egress
from integration.dead_letter import DeadLetterOps, DeadLetterStore
from integration.worker import AckOutbox, EdgeEscalationReporter
from shared.signing import derive_public_key, sign_payload

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_800_000_000.0


def instruction(key="k1", expires_at=NOW + 3600, text="合成本文"):
    base = Instruction(instruction_id=f"i-{key}", idempotency_key=key,
                       action="post", channel_id="c1", text=text,
                       expires_at=expires_at)
    return replace(base, signature=sign_payload(base.payload(),
                                                PRIVATE_KEY))


class FailingSender:
    def __init__(self):
        self.calls = []
        self.fail = True

    def __call__(self, inst):
        self.calls.append(inst.idempotency_key)
        if self.fail:
            raise RuntimeError("synthetic failure")
        return f"msg-{len(self.calls)}"


class TestDeadLetterOps(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.tmp.name) / "edge.db")
        self.sender = FailingSender()
        self.egress = Egress(PUBLIC_KEY, sender=self.sender,
                             max_attempts=2, db_path=self.db)
        self.outbox = AckOutbox(self.db, max_attempts=1)
        self.store = DeadLetterStore(self.db)
        self.reporter = EdgeEscalationReporter(
            self.outbox.enqueue_edge_escalation)
        self.ops = DeadLetterOps(self.egress, self.outbox, self.store,
                                 reporter=self.reporter)

    def tearDown(self):
        self.egress.close()
        self.outbox.close()
        self.store.close()
        self.tmp.cleanup()

    def _dead_egress(self, key="k1", now=NOW, **over):
        ack = self.egress.deliver(instruction(key, **over), now)
        self.assertEqual(ack.status, "dead_letter")
        return ack

    def _dead_ack(self, request_id="r1", now=NOW):
        self.outbox.enqueue(request_id, False, "dead_letter", 2, now)

        class Down:
            def send_ack(self, payload):
                raise ConnectionError("core down")

        self.outbox.flush(Down(), now)
        self.assertEqual(len(self.outbox.dead_letters()), 1)

    def test_list_metadata_only_and_summary(self):
        self._dead_egress()
        self._dead_ack(now=NOW + 10)
        self.store.add_pending_dead("e1", 5, "core_unavailable",
                                    NOW + 20)
        listing = self.ops.list(NOW + 30)
        self.assertEqual(listing["egress"]["count"], 1)
        self.assertEqual(listing["egress"]["oldest_at"], NOW)
        self.assertEqual(listing["egress"]["reason_codes"],
                         {"RuntimeError": 1})
        self.assertEqual(listing["ack"]["oldest_at"], NOW + 10)
        self.assertEqual(listing["pending"]["reason_codes"],
                         {"core_unavailable": 1})
        # 本文・宛先は一覧のどこにも出ない。
        blob = json.dumps(listing, ensure_ascii=False)
        self.assertNotIn("合成本文", blob)
        self.assertNotIn("c1", blob)
        summary = self.ops.summary(NOW + 30)
        self.assertEqual(summary["total"], 3)
        self.assertNotIn("items", json.dumps(summary))

    def test_egress_resend_success_and_no_double_post(self):
        self._dead_egress()
        self.reporter.observe("dead_letter_backlog", True,
                              "dead_letter_backlog", NOW)
        result = self.ops.resend("egress", "k1", operator="op-a",
                                 reason_code="gateway_recovered",
                                 now=NOW + 60)
        self.assertTrue(result["ok"])
        self.assertEqual(result["backlog_after"], 0)
        # 二重再送は拒否される（既にpending）。
        again = self.ops.resend("egress", "k1", operator="op-a",
                                reason_code="operator_retry",
                                now=NOW + 61)
        self.assertFalse(again["ok"])
        self.assertEqual(again["refused"][0]["code"], "not_dead_letter")
        # 実送信は既存retry_pending。成功は1回だけ。
        self.sender.fail = False
        acks = self.egress.retry_pending(NOW + 62)
        self.assertEqual([a.status for a in acks], ["delivered"])
        self.assertEqual(self.egress.retry_pending(NOW + 63), [])
        # 同じ指示の再提示はduplicateで二重投稿しない。
        dup = self.egress.deliver(instruction("k1"), NOW + 64)
        self.assertEqual(dup.status, "duplicate")
        self.assertEqual(self.sender.calls.count("k1"), 3)  # 失敗2+成功1
        # resolved報告がack outboxへ預けられている。
        transport = MockAckTransport()
        self.outbox.flush(transport, NOW + 100)
        reports = [p["metadata"] for p in transport.sent
                   if p["status"] == "edge_escalation"]
        self.assertEqual([(r["kind"], r["state"]) for r in reports],
                         [("dead_letter_backlog", "active"),
                          ("dead_letter_backlog", "resolved")])
        audit = self.ops.audit_log()
        self.assertEqual(
            [(a["operator"], a["action"], a["kind"],
              a["target_count"], a["reason_code"]) for a in audit],
            [("op-a", "resend", "egress", 1, "gateway_recovered"),
             ("op-a", "resend", "egress", 0, "operator_retry")])

    def test_ack_resend_after_core_recovery(self):
        # Core停止中に事象報告ack自体がdead letter化した分を、
        # 復旧後に再送して届ける（第273波残件2）。
        self.outbox.enqueue_edge_escalation(
            "dead_letter_backlog:active:1:1",
            {"kind": "dead_letter_backlog", "state": "active",
             "reason_code": "dead_letter_backlog", "event_at": NOW},
            NOW)

        class Down:
            def send_ack(self, payload):
                raise ConnectionError("core down")

        self.outbox.flush(Down(), NOW)
        self.assertEqual(len(self.outbox.dead_letters()), 1)
        result = self.ops.resend("ack", None, operator="op-b",
                                 reason_code="core_recovered",
                                 now=NOW + 3600)
        self.assertTrue(result["ok"])
        self.assertEqual(result["backlog_after"], 0)
        transport = MockAckTransport()
        flushed = self.outbox.flush(transport, NOW + 3601)
        # 事象報告ack＋整理監査要約ack（第275波）の2件。
        self.assertEqual(flushed.sent, 2)
        self.assertEqual(transport.sent[0]["metadata"]["kind"],
                         "dead_letter_backlog")
        # 二重再送は拒否（送信済み）。
        again = self.ops.resend(
            "ack", "edge-escalation:dead_letter_backlog:active:1:1",
            operator="op-b", reason_code="operator_retry",
            now=NOW + 3602)
        self.assertEqual(again["refused"][0]["code"], "not_dead_letter")

    def test_discard_requires_reason_and_purges_body(self):
        self._dead_egress()
        with self.assertRaises(ValueError):
            self.ops.discard("egress", "k1", operator="op-a",
                             reason_code="", now=NOW + 10)
        with self.assertRaises(ValueError):
            self.ops.discard("egress", "k1", operator="op-a",
                             reason_code="free text reason",
                             now=NOW + 10)
        with self.assertRaises(ValueError):
            self.ops.discard("egress", "k1", operator="",
                             reason_code="stale_expired", now=NOW + 10)
        # 拒否時は状態が変わらない。
        self.assertEqual(self.ops.backlog_count(NOW + 10), 1)
        result = self.ops.discard("egress", "k1", operator="op-a",
                                  reason_code="stale_expired",
                                  now=NOW + 20)
        self.assertTrue(result["ok"])
        self.assertEqual(result["backlog_after"], 0)
        # 本文はDBから消去され、墓標だけが残る。
        conn = sqlite3.connect(self.db)
        row = conn.execute(
            "SELECT status, instruction_json FROM outbox"
            " WHERE idempotency_key = 'k1'").fetchone()
        conn.close()
        self.assertEqual(row, ("discarded", "{}"))
        # 同じ冪等キーの再提示でも投稿されない。
        self.sender.fail = False
        ack = self.egress.deliver(instruction("k1"), NOW + 30)
        self.assertEqual(ack.status, "discarded")
        self.assertEqual(self.sender.calls.count("k1"), 2)
        audit = self.ops.audit_log()
        self.assertEqual(len(audit), 1)
        self.assertEqual(audit[0]["action"], "discard")
        self.assertEqual(audit[0]["reason_code"], "stale_expired")
        self.assertNotIn("合成本文", json.dumps(audit,
                                                ensure_ascii=False))

    def test_expired_egress_resend_refused_then_discard(self):
        self._dead_egress(expires_at=NOW + 120)
        result = self.ops.resend("egress", "k1", operator="op-a",
                                 reason_code="gateway_recovered",
                                 now=NOW + 600)
        self.assertFalse(result["ok"])
        self.assertEqual(result["refused"][0]["code"],
                         "instruction_expired")
        self.assertEqual(result["backlog_after"], 1)
        listing = self.ops.list(NOW + 600, kind="egress")
        self.assertTrue(listing["egress"]["items"][0]["expired"])
        discarded = self.ops.discard("egress", "k1", operator="op-a",
                                     reason_code="stale_expired",
                                     now=NOW + 601)
        self.assertTrue(discarded["ok"])
        self.assertEqual(discarded["backlog_after"], 0)

    def test_requeue_limit_and_interval(self):
        # reporter報告ack自体の滞留と混ざらないよう未注入で数える。
        self.ops = DeadLetterOps(self.egress, self.outbox, self.store)
        self._dead_ack()
        # 1回目再送→再び失敗でdead letter化。
        self.assertTrue(self.ops.resend(
            "ack", "r1", operator="op", reason_code="core_recovered",
            now=NOW + 100)["ok"])

        class Down:
            def send_ack(self, payload):
                raise ConnectionError("core down")

        self.outbox.flush(Down(), NOW + 100)
        # 最小間隔（60秒）未満の再送は拒否。
        soon = self.ops.resend("ack", "r1", operator="op",
                               reason_code="operator_retry",
                               now=NOW + 130)
        self.assertEqual(soon["refused"][0]["code"], "requeue_too_soon")
        # 間隔を空ければ再送でき、上限3回で打ち切られる。
        for at in (NOW + 200, NOW + 400):
            self.assertTrue(self.ops.resend(
                "ack", "r1", operator="op",
                reason_code="operator_retry", now=at)["ok"])
            self.outbox.flush(Down(), at)
        limited = self.ops.resend("ack", "r1", operator="op",
                                  reason_code="operator_retry",
                                  now=NOW + 1000)
        self.assertEqual(limited["refused"][0]["code"], "requeue_limit")
        # 上限到達後は破棄で整理できる。
        self.assertTrue(self.ops.discard(
            "ack", "r1", operator="op",
            reason_code="no_longer_needed", now=NOW + 1001)["ok"])
        self.assertEqual(self.ops.backlog_count(NOW + 1001), 0)

    def test_pending_tombstone_discard_only(self):
        self.store.add_pending_dead("e1", 5, "core_unavailable", NOW)
        resend = self.ops.resend("pending", "e1", operator="op",
                                 reason_code="core_recovered",
                                 now=NOW + 10)
        self.assertFalse(resend["ok"])
        self.assertEqual(resend["refused"][0]["code"], "not_resendable")
        self.assertEqual(resend["backlog_after"], 1)
        discard = self.ops.discard("pending", "e1", operator="op",
                                   reason_code="superseded",
                                   now=NOW + 20)
        self.assertTrue(discard["ok"])
        self.assertEqual(discard["backlog_after"], 0)
        # 再起動相当（別接続）でも墓標・監査が残る。
        store2 = DeadLetterStore(self.db)
        try:
            self.assertEqual(store2.pending_dead_letters(), [])
            self.assertEqual(len(store2.audit_log()), 2)
        finally:
            store2.close()

    def test_external_cli_cleanup_seen_by_resident(self):
        # 整理CLI相当の別プロセスが同じDBを整理し、常駐側の
        # 観測（dead_letters / retry_pending）が取り込む。
        self._dead_egress()
        cli_egress = Egress(PUBLIC_KEY, db_path=self.db)
        cli_ops = DeadLetterOps(cli_egress, AckOutbox(self.db),
                                DeadLetterStore(self.db))
        try:
            result = cli_ops.resend("egress", "k1", operator="cli-op",
                                    reason_code="gateway_recovered",
                                    now=NOW + 60)
            self.assertTrue(result["ok"])
        finally:
            cli_egress.close()
        self.assertEqual(self.egress.dead_letters(), [])
        self.sender.fail = False
        acks = self.egress.retry_pending(NOW + 61)
        self.assertEqual([a.status for a in acks], ["delivered"])
        self.assertEqual(self.sender.calls.count("k1"), 3)


if __name__ == "__main__":
    unittest.main()
