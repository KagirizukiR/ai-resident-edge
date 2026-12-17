"""memory kind列（text / voice_transcript / 旧行NULL）の移行と削除契約。

- 音声同意撤回: kind=voice_transcript分だけ消え、text分とkind不明の
  旧行は不変。
- 削除請求: kindを問わず全削除（旧行・固定事実含む）。
- 保持期間180日sweep: kind別に同じ境界で消え、内訳が報告される。
- 既存DB移行: kind列の無い旧DBを開くと列が追加され、旧行は
  kind=NULL（不明）のまま残る（後方互換）。
"""
import hashlib
import pathlib
import sqlite3
import tempfile
import unittest

from edge.candidate import CandidateExtractor
from edge.consent import ConsentStore
from edge.egress import Egress
from edge.guard import Guard
from edge.memory import (MEMORY_KIND_TEXT, MEMORY_KIND_UNKNOWN,
                         MEMORY_KIND_VOICE_TRANSCRIPT, MemoryStore)
from edge.retention import DAY, RetentionSweeper
from integration.adapter import IntegrationAdapter
from shared.signing import derive_public_key

NOW = 1_700_000_000.0


def _legacy_db(path: str) -> None:
    """kind列追加前（移行v4時点）のmemoryテーブルだけを持つ旧DB。"""
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            "CREATE TABLE memory ("
            " id INTEGER PRIMARY KEY AUTOINCREMENT,"
            " channel_id TEXT NOT NULL,"
            " author_id TEXT NOT NULL,"
            " text TEXT NOT NULL,"
            " created_at REAL NOT NULL)")
        conn.execute(
            "CREATE TABLE schema_migrations ("
            " namespace TEXT NOT NULL, version INTEGER NOT NULL,"
            " PRIMARY KEY (namespace, version))")
        for version in (1, 2, 3, 4):
            conn.execute(
                "INSERT INTO schema_migrations VALUES ('edge.memory', ?)",
                (version,))
        conn.execute(
            "CREATE TABLE pinned_facts ("
            " id INTEGER PRIMARY KEY AUTOINCREMENT,"
            " channel_id TEXT NOT NULL, author_id TEXT NOT NULL,"
            " category TEXT NOT NULL, text TEXT NOT NULL,"
            " created_at REAL NOT NULL, expires_at REAL,"
            " UNIQUE(channel_id, author_id, category, text))")
        conn.executemany(
            "INSERT INTO memory(channel_id, author_id, text, created_at)"
            " VALUES (?, ?, ?, ?)",
            [("c1", "u1", "LEGACY-U1", NOW),
             ("c1", "u1", "LEGACY-U1-OLD", NOW - 181 * DAY),
             ("c1", "u2", "LEGACY-U2", NOW)])
        conn.commit()
    finally:
        conn.close()


class TestMemoryKindMigration(unittest.TestCase):
    def test_legacy_db_gains_kind_column_rows_stay_unknown(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(pathlib.Path(tmp) / "edge.db")
            _legacy_db(db)
            memory = MemoryStore(db)
            try:
                # 旧行は不明のまま: 音声分として数えられず、撤回削除
                # （delete_user_kind）でも消えない。
                self.assertEqual(memory.count_user("u1"), 2)
                self.assertEqual(
                    memory.count_user_kind(
                        "u1", MEMORY_KIND_VOICE_TRANSCRIPT), 0)
                self.assertEqual(
                    memory.delete_user_kind(
                        "u1", MEMORY_KIND_VOICE_TRANSCRIPT), 0)
                self.assertEqual(memory.count_user("u1"), 2)
                # 新規行はkind付きで書ける。
                memory.record("c1", "u1", "VOICE-NEW", NOW,
                              kind=MEMORY_KIND_VOICE_TRANSCRIPT)
                memory.record("c1", "u1", "TEXT-NEW", NOW)
                self.assertEqual(
                    memory.count_user_kind(
                        "u1", MEMORY_KIND_VOICE_TRANSCRIPT), 1)
                self.assertEqual(
                    memory.count_user_kind("u1", MEMORY_KIND_TEXT), 1)
                # 撤回相当: 音声分だけ消え、text分・旧行・他者は不変。
                self.assertEqual(
                    memory.delete_user_kind(
                        "u1", MEMORY_KIND_VOICE_TRANSCRIPT), 1)
                self.assertEqual(memory.count_user("u1"), 3)
                self.assertEqual(memory.count_user("u2"), 1)
            finally:
                memory.close()
            # 再オープンしても移行は再適用されず、データが残る。
            memory = MemoryStore(db)
            try:
                self.assertEqual(memory.count_user("u1"), 3)
            finally:
                memory.close()

    def test_unknown_kind_is_not_writable(self):
        memory = MemoryStore()
        with self.assertRaises(ValueError):
            memory.record("c1", "u1", "x", NOW, kind=MEMORY_KIND_UNKNOWN)
        with self.assertRaises(ValueError):
            memory.record("c1", "u1", "x", NOW, kind="mention")
        with self.assertRaises(ValueError):
            memory.delete_user_kind("u1", MEMORY_KIND_UNKNOWN)
        self.assertEqual(memory.count(), 0)


class TestMemoryKindDeletion(unittest.TestCase):
    def _seed(self, memory: MemoryStore) -> None:
        memory.record("c1", "u1", "TEXT-U1", NOW, kind=MEMORY_KIND_TEXT)
        memory.record("c1", "u1", "VOICE-U1-A", NOW,
                      kind=MEMORY_KIND_VOICE_TRANSCRIPT)
        memory.record("c1", "u1", "VOICE-U1-B", NOW,
                      kind=MEMORY_KIND_VOICE_TRANSCRIPT)
        memory.record("c1", "u2", "VOICE-U2", NOW,
                      kind=MEMORY_KIND_VOICE_TRANSCRIPT)
        memory.record("c1", "u2", "TEXT-U2", NOW, kind=MEMORY_KIND_TEXT)

    def test_revoke_deletes_voice_only_text_unchanged(self):
        memory = MemoryStore()
        self._seed(memory)
        self.assertEqual(
            memory.delete_user_kind("u1", MEMORY_KIND_VOICE_TRANSCRIPT),
            2)
        self.assertEqual(
            memory.count_user_kind("u1", MEMORY_KIND_VOICE_TRANSCRIPT), 0)
        self.assertEqual(
            memory.count_user_kind("u1", MEMORY_KIND_TEXT), 1)
        self.assertEqual(memory.count_user("u2"), 2)
        # 再撤回は0件。
        self.assertEqual(
            memory.delete_user_kind("u1", MEMORY_KIND_VOICE_TRANSCRIPT),
            0)

    def test_deletion_request_erases_all_kinds_and_legacy(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(pathlib.Path(tmp) / "edge.db")
            _legacy_db(db)
            memory = MemoryStore(db)
            consent = ConsentStore(db)
            try:
                self._seed(memory)
                memory.pin_fact("c1", "u1", "safety", "固定事実", NOW)
                consent.grant("u1", "voice_transcription", NOW)
                sweeper = RetentionSweeper(memory, consent, db_path=db)
                sweeper.request_deletion("u1", NOW)
                completed = sweeper.process_deletion_requests(NOW)
                # 旧行2＋text1＋voice2＋固定1 = 6。他者は不変。
                self.assertEqual(completed[0].deleted_count, 6)
                self.assertEqual(completed[0].status, "completed")
                self.assertEqual(memory.count_user("u1"), 0)
                self.assertEqual(memory.count_user("u2"), 3)
                self.assertFalse(
                    consent.is_consented("u1", "voice_transcription"))
                sweeper.close()
            finally:
                consent.close()
                memory.close()


class TestMemoryKindSweep(unittest.TestCase):
    def test_purge_expired_per_kind_same_boundary(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(pathlib.Path(tmp) / "edge.db")
            _legacy_db(db)  # u1旧行: NOW と NOW-181日、u2旧行: NOW
            memory = MemoryStore(db)
            try:
                for kind in (MEMORY_KIND_TEXT,
                             MEMORY_KIND_VOICE_TRANSCRIPT):
                    memory.record("c1", "u1", f"{kind}-old",
                                  NOW - 180 * DAY - 1, kind=kind)
                    memory.record("c1", "u1", f"{kind}-boundary",
                                  NOW - 180 * DAY, kind=kind)
                    memory.record("c1", "u1", f"{kind}-new", NOW, kind=kind)
                # kind別: 期限切れ1件だけ消え、境界・新規は残る。
                self.assertEqual(
                    memory.purge_expired(
                        NOW, 180 * DAY, kind=MEMORY_KIND_TEXT), 1)
                self.assertEqual(
                    memory.count_user_kind("u1", MEMORY_KIND_TEXT), 2)
                self.assertEqual(
                    memory.purge_expired(
                        NOW, 180 * DAY,
                        kind=MEMORY_KIND_VOICE_TRANSCRIPT), 1)
                self.assertEqual(
                    memory.count_user_kind(
                        "u1", MEMORY_KIND_VOICE_TRANSCRIPT), 2)
                # 旧行（unknown）も同じ境界で消える。
                self.assertEqual(
                    memory.purge_expired(
                        NOW, 180 * DAY, kind=MEMORY_KIND_UNKNOWN), 1)
                self.assertEqual(memory.count_user("u1"), 5)
                self.assertEqual(memory.count_user("u2"), 1)
            finally:
                memory.close()

    def test_sweeper_reports_by_kind(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(pathlib.Path(tmp) / "edge.db")
            _legacy_db(db)
            memory = MemoryStore(db)
            consent = ConsentStore(db)
            try:
                memory.record("c1", "u1", "text-old", NOW - 181 * DAY,
                              kind=MEMORY_KIND_TEXT)
                memory.record("c1", "u1", "voice-old", NOW - 181 * DAY,
                              kind=MEMORY_KIND_VOICE_TRANSCRIPT)
                memory.record("c1", "u1", "voice-boundary",
                              NOW - 180 * DAY,
                              kind=MEMORY_KIND_VOICE_TRANSCRIPT)
                sweeper = RetentionSweeper(memory, consent, db_path=db)
                report = sweeper.run_sweep(NOW)
                self.assertEqual(
                    dict(report.memory_deleted_by_kind),
                    {"text": 1, "voice_transcript": 1, "unknown": 1})
                self.assertEqual(report.memory_deleted, 3)
                # 境界の音声分と新しい旧行は残る。
                self.assertEqual(
                    memory.count_user_kind(
                        "u1", MEMORY_KIND_VOICE_TRANSCRIPT), 1)
                self.assertEqual(memory.count_user("u1"), 2)
                sweeper.close()
            finally:
                consent.close()
                memory.close()


class TestAdapterRecordsKind(unittest.TestCase):
    def test_voice_candidate_recorded_as_voice_transcript(self):
        public_key = derive_public_key(hashlib.sha256(
            b"ai-resident-test-only-signing-seed").digest())
        memory = MemoryStore()
        consent = ConsentStore()
        consent.grant("u1", "voice_transcription", NOW - 10)
        adapter = IntegrationAdapter(
            extractor=CandidateExtractor({"c1"}, self_author_id="self"),
            memory=memory, consent=consent,
            guard=Guard({"c1"}, max_posts_per_hour=30, max_consecutive=2),
            egress=Egress(public_key), core=None,
            verify_public_key=public_key, tenant_id="tenant-a",
            token="test-token")
        adapter.prepare(
            {"event_id": "v1", "channel_id": "c1", "author_id": "u1",
             "text": "音声の本文", "created_at": NOW,
             "kind": "voice_transcript"}, NOW)
        adapter.prepare(
            {"event_id": "t1", "channel_id": "c1", "author_id": "u1",
             "text": "テキストの本文", "created_at": NOW,
             "mentions_self": True}, NOW)
        self.assertEqual(
            memory.count_user_kind("u1", MEMORY_KIND_VOICE_TRANSCRIPT), 1)
        self.assertEqual(
            memory.count_user_kind("u1", MEMORY_KIND_TEXT), 1)
        # 撤回相当で音声分だけ消える。
        self.assertEqual(
            memory.delete_user_kind("u1", MEMORY_KIND_VOICE_TRANSCRIPT),
            1)
        self.assertEqual(
            memory.count_user_kind("u1", MEMORY_KIND_TEXT), 1)


if __name__ == "__main__":
    unittest.main()
