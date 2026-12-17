"""dead letter整理監査のhash連鎖テスト（レーンA第275波）。

連鎖生成・verify正常、改竄／削除／順序入替の検知、旧行移行
（推定生成なし・アンカー明示）、監査要約のack outbox預け入れを
検証する。合成データのみ。実接続なし。
"""
import sqlite3
import tempfile
import unittest
from pathlib import Path

from edge.egress import Egress
from integration.dead_letter import DeadLetterOps, DeadLetterStore
from integration.worker import AckOutbox
from shared.signing import derive_public_key
import hashlib

PUBLIC_KEY = derive_public_key(hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest())

NOW = 1_800_000_000.0


def record(store, n, at=NOW):
    return store.record_audit(
        at=at + n, operator="op", action="discard", kind="ack",
        target_count=n, reason_code="stale_expired",
        result_code="ok")


class TestAuditChain(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.tmp.name) / "edge.db")
        self.store = DeadLetterStore(self.db)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def sql(self, statement, params=()):
        conn = sqlite3.connect(self.db)
        try:
            conn.execute(statement, params)
            conn.commit()
        finally:
            conn.close()

    def test_chain_links_and_verifies(self):
        rows = [record(self.store, n) for n in (1, 2, 3)]
        self.assertTrue(rows[0]["prev_hash"].startswith("anchor:0:"))
        self.assertEqual(rows[1]["prev_hash"], rows[0]["row_hash"])
        self.assertEqual(rows[2]["prev_hash"], rows[1]["row_hash"])
        result = self.store.verify_audit()
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["audit_count"], 3)
        self.assertEqual(result["chained_count"], 3)
        self.assertEqual(result["legacy_count"], 0)
        self.assertEqual(result["head_hash"], rows[2]["row_hash"])

    def test_tampered_row_detected(self):
        for n in (1, 2, 3):
            record(self.store, n)
        self.sql("UPDATE dead_letter_audit SET target_count = 99"
                 " WHERE id = 2")
        result = self.store.verify_audit()
        self.assertFalse(result["ok"])
        self.assertEqual(result["verify_code"], "tamper_detected")
        self.assertIn("row_hash_mismatch", result["problems"])

    def test_deleted_middle_row_detected(self):
        for n in (1, 2, 3):
            record(self.store, n)
        self.sql("DELETE FROM dead_letter_audit WHERE id = 2")
        result = self.store.verify_audit()
        self.assertFalse(result["ok"])
        self.assertIn("prev_hash_mismatch", result["problems"])

    def test_swapped_rows_detected(self):
        for n in (1, 2, 3):
            record(self.store, n)
        # 2行の内容を入れ替える（id・hashはそのまま）。
        self.sql("UPDATE dead_letter_audit SET target_count ="
                 " CASE id WHEN 1 THEN 2 WHEN 2 THEN 1 END"
                 " WHERE id IN (1, 2)")
        result = self.store.verify_audit()
        self.assertFalse(result["ok"])

    def test_anchor_deletion_detected(self):
        record(self.store, 1)
        self.sql("DELETE FROM dead_letter_audit_chain")
        result = self.store.verify_audit()
        self.assertFalse(result["ok"])
        self.assertIn("anchor_missing", result["problems"])
        with self.assertRaises(RuntimeError):
            record(self.store, 2)

    def test_legacy_rows_anchored_without_fabricated_hashes(self):
        # 連鎖化前（migration v1のみ）のDBを再現する。
        legacy_db = str(Path(self.tmp.name) / "legacy.db")
        conn = sqlite3.connect(legacy_db)
        conn.execute(
            "CREATE TABLE dead_letter_audit ("
            " id INTEGER PRIMARY KEY AUTOINCREMENT,"
            " at REAL NOT NULL, operator TEXT NOT NULL,"
            " action TEXT NOT NULL, kind TEXT NOT NULL,"
            " target_count INTEGER NOT NULL,"
            " reason_code TEXT NOT NULL, result_code TEXT NOT NULL)")
        conn.execute(
            "CREATE TABLE pending_dead_letters ("
            " event_id TEXT PRIMARY KEY,"
            " attempts INTEGER NOT NULL DEFAULT 0,"
            " reason TEXT NOT NULL DEFAULT '',"
            " at REAL NOT NULL DEFAULT 0)")
        conn.execute(
            "CREATE TABLE schema_migrations ("
            " namespace TEXT NOT NULL, version INTEGER NOT NULL,"
            " PRIMARY KEY (namespace, version))")
        conn.execute(
            "INSERT INTO schema_migrations VALUES"
            " ('integration.dead_letter', 1)")
        conn.execute(
            "INSERT INTO dead_letter_audit"
            "(at, operator, action, kind, target_count, reason_code,"
            " result_code) VALUES (?, 'op', 'discard', 'ack', 1,"
            " 'stale_expired', 'ok')", (NOW,))
        conn.commit()
        conn.close()

        store = DeadLetterStore(legacy_db)
        try:
            row = record(store, 2)
            # 旧行へhashは推定生成されず、連鎖はアンカーから始まる。
            self.assertTrue(
                row["prev_hash"].startswith("anchor:1:"), row)
            log = store.audit_log()
            self.assertEqual(log[0]["row_hash"], "")
            result = store.verify_audit()
            self.assertTrue(result["ok"], result)
            self.assertEqual(result["legacy_count"], 1)
            self.assertEqual(result["chained_count"], 1)
            # アンカー確定後の旧行改変はdigest不一致で検知する。
            conn = sqlite3.connect(legacy_db)
            conn.execute(
                "UPDATE dead_letter_audit SET target_count = 7"
                " WHERE id = 1")
            conn.commit()
            conn.close()
            result = store.verify_audit()
            self.assertFalse(result["ok"])
            self.assertIn("legacy_rows_modified", result["problems"])
        finally:
            store.close()

    def test_ops_enqueues_audit_summary(self):
        outbox = AckOutbox(self.db, max_attempts=1)
        self.store.add_pending_dead("e1", 3, "core_unavailable", NOW)
        ops = DeadLetterOps(
            Egress(PUBLIC_KEY, db_path=self.db), outbox, self.store)
        result = ops.discard("pending", "e1", operator="op",
                             reason_code="no_longer_needed", now=NOW)
        self.assertTrue(result["ok"])
        self.assertEqual(result["audit"]["verify_code"], "ok")
        self.assertEqual(result["audit"]["audit_count"], 1)
        conn = sqlite3.connect(self.db)
        try:
            rows = conn.execute(
                "SELECT request_id, status, metadata_json"
                " FROM ack_outbox").fetchall()
        finally:
            conn.close()
        self.assertEqual(len(rows), 1)
        self.assertTrue(rows[0][0].startswith("dead-letter-audit:"))
        self.assertEqual(rows[0][1], "dead_letter_audit")
        self.assertNotIn("op", rows[0][2].replace("verify_code", ""))
        # 同じ要約のverify再報告も新しい観測として預けられる
        # （切り捨て後の再報告をCore後退検知へ届けるため）。
        ops.verify_audit(NOW + 1)
        self.assertEqual(outbox.pending_count(), 2)
        # 要約ackがdead letter化しても滞留には数えず、次の
        # verify再報告でpendingへ復活する（状態同期）。
        class Down:
            def send_ack(self, payload):
                raise ConnectionError("core down")
        outbox.flush(Down(), NOW + 2)
        self.assertEqual(outbox.dead_letters(), [])
        self.assertEqual(
            outbox.dead_letter_audit_report_state(),
            {"dead_letter": 2})
        self.assertEqual(ops.backlog_count(NOW + 2), 0)
        ops.verify_audit(NOW + 3)
        self.assertEqual(outbox.pending_count(), 1)
        outbox.close()


if __name__ == "__main__":
    unittest.main()
