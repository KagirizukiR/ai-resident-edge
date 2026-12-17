"""頻度上限投稿時刻列の永続化と配送直後落下窓の照合の回帰テスト。

レーンC第240波: guard の投稿時刻列（max_posts_per_hour）をSQLiteへ
永続化して再起動後に復元し、配送直後・活動保存前に落ちた分を
計上マーク×egress outbox照合で1回だけ補正する（二重計上しない）。
時刻・数値・冪等キーだけを持ち本文字段は無い。破損は初期値＋
ログ明示、窓外時刻は機械的に落とす。実Discord・実Core接続は
行わない。
"""
import hashlib
import sqlite3
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from edge.activity_state import ActivityStateStore
from edge.candidate import CandidateExtractor
from edge.consent import ConsentStore
from edge.egress import Egress
from edge.guard import Guard
from edge.memory import MemoryStore
from integration.adapter import IntegrationAdapter
from integration.notes import PeriodicGenerator
from shared.signing import derive_public_key, sign_payload
from shared.wire import Action, GenerationKind, WireInstruction

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-signing-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_700_000_000.0
TENANT = "tenant-a"


class CapturingCore:
    def handle_decide(self, *, request_id, destination, now=None,
                      delivery_action="post", **_kwargs):
        unsigned = WireInstruction(
            tenant_id=TENANT, request_id=request_id, action=Action.SPEAK,
            destination=destination, text="応答です",
            expires_at=(now or NOW) + 600, signature="", model="haiku",
            estimated_yen=0.001, instruction_id=request_id,
            idempotency_key=request_id, delivery_action=delivery_action)
        return replace(unsigned, signature=sign_payload(
            unsigned.payload(), PRIVATE_KEY))


def mention(event_id, at, channel="c1"):
    return {"event_id": event_id, "channel_id": channel,
            "author_id": "u1", "text": "質問です", "created_at": at,
            "mentions_self": True}


def make_adapter(db_path, logs=None, store=None, max_per_hour=30):
    guard = Guard({"c1", "c2"}, max_posts_per_hour=max_per_hour,
                  max_consecutive=2)
    adapter = IntegrationAdapter(
        extractor=CandidateExtractor({"c1", "c2"}, self_author_id="self"),
        memory=MemoryStore(db_path), consent=ConsentStore(db_path),
        guard=guard, egress=Egress(PUBLIC_KEY, db_path=db_path),
        core=CapturingCore(), verify_public_key=PUBLIC_KEY,
        tenant_id=TENANT, token="t",
        activity_store=store if store is not None
        else ActivityStateStore(db_path),
        activity_log=(logs.append if logs is not None else None))
    return adapter, guard


class TestPostTimeStore(unittest.TestCase):
    def test_roundtrip_dedup_prune_and_schema(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            store = ActivityStateStore(db)
            self.assertTrue(store.append_post_time("c1", NOW, "k1"))
            # 同じ冪等キーは二重に入れない。
            self.assertFalse(store.append_post_time("c1", NOW, "k1"))
            self.assertTrue(store.append_post_time("c1", NOW + 60, "k2"))
            times, corrupt = ActivityStateStore(db).load_post_times()
            self.assertEqual(corrupt, [])
            self.assertEqual(times["c1"], [("k1", NOW), ("k2", NOW + 60)])
            # 窓外（1時間以上前）は追加時に機械的に落とす。
            store.append_post_time("c1", NOW + 3601, "k3")
            times, _ = ActivityStateStore(db).load_post_times()
            self.assertEqual([k for k, _t in times["c1"]], ["k2", "k3"])
            conn = sqlite3.connect(db)
            for table, expected in (
                    ("edge_post_times",
                     ["delivery_key", "channel_id", "posted_at"]),
                    ("edge_delivery_count_marks",
                     ["idempotency_key", "channel_id", "scope",
                      "posted_at", "activity_at", "counted",
                      "created_at", "counted_at"])):
                columns = [row[1] for row in conn.execute(
                    f"PRAGMA table_info({table})")]
                self.assertEqual(columns, expected)

    def test_corrupt_post_time_and_mark_rows_dropped_with_reason(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            store = ActivityStateStore(db)
            store.append_post_time("c1", NOW, "k1")
            conn = sqlite3.connect(db)
            conn.execute(
                "INSERT INTO edge_post_times VALUES"
                " ('bad1', 'c1', '本文らしき文字列')")
            conn.execute(
                "INSERT INTO edge_delivery_count_marks VALUES"
                " ('bad2', 'c1', 'adapter', 'x', ?, 0, ?, 0)",
                (NOW, NOW))
            conn.commit()
            times, corrupt = ActivityStateStore(db).load_post_times()
            self.assertEqual(times["c1"], [("k1", NOW)])
            self.assertEqual(corrupt, ["posted_at_invalid"])
            marks, mark_corrupt = \
                ActivityStateStore(db).pending_delivery_counts()
            self.assertEqual(marks, [])
            self.assertEqual(mark_corrupt, ["mark_time_invalid"])
            # 破損行は削除済みで再発しない。
            _times, corrupt2 = ActivityStateStore(db).load_post_times()
            self.assertEqual(corrupt2, [])

    def test_migration_from_v1_activity_table(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            conn = sqlite3.connect(db)
            conn.execute(
                "CREATE TABLE edge_activity_state ("
                " channel_id TEXT PRIMARY KEY,"
                " last_activity_at REAL NOT NULL"
                " CHECK (last_activity_at > 0),"
                " consecutive_posts INTEGER NOT NULL DEFAULT 0"
                " CHECK (consecutive_posts >= 0),"
                " updated_at REAL NOT NULL CHECK (updated_at > 0))")
            conn.execute(
                "INSERT INTO edge_activity_state VALUES (?, ?, ?, ?)",
                ("c1", NOW, 2, NOW))
            conn.execute(
                "CREATE TABLE schema_migrations ("
                " namespace TEXT NOT NULL, version INTEGER NOT NULL,"
                " PRIMARY KEY (namespace, version))")
            conn.execute(
                "INSERT INTO schema_migrations VALUES"
                " ('edge.activity_state', 1)")
            conn.commit()
            store = ActivityStateStore(db)
            states, corrupt = store.load()
            self.assertEqual(corrupt, [])
            self.assertEqual(states["c1"].consecutive_posts, 2)
            self.assertTrue(store.append_post_time("c1", NOW + 60, "k1"))
            times, _ = store.load_post_times()
            self.assertEqual(times["c1"], [("k1", NOW + 60)])


class TestFrequencyLimitAcrossRestart(unittest.TestCase):
    def test_limit_kept_after_restart_and_window_expires(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            adapter, _guard = make_adapter(db, max_per_hour=3)
            for i in range(3):
                result = adapter.process_event(
                    mention(f"m{i}", NOW + i), NOW + i)
                self.assertEqual(result.status, "delivered")
            # 上限到達後は再起動前でも拒否される。
            result = adapter.process_event(
                mention("m3", NOW + 3), NOW + 3)
            self.assertEqual(result.status, "rejected")
            self.assertEqual(result.reason, "frequency_limit")

            # 再起動: 投稿時刻列が復元され上限が維持される。
            logs = []
            adapter2, guard2 = make_adapter(
                db, logs, max_per_hour=3)
            self.assertEqual(
                len(guard2.post_times_snapshot()["c1"]), 3)
            self.assertTrue(any(
                log["event"] == "edge.activity_state.restored"
                and log["channels"]["c1"]["post_time_count"] == 3
                for log in logs))
            result = adapter2.process_event(
                mention("m4", NOW + 10), NOW + 10)
            self.assertEqual(result.status, "rejected")
            self.assertEqual(result.reason, "frequency_limit")

            # 窓（1時間）を過ぎれば古い時刻は落とされ再び通る。
            result = adapter2.process_event(
                mention("m5", NOW + 3601), NOW + 3601)
            self.assertEqual(result.status, "delivered")
            times, _ = ActivityStateStore(db).load_post_times()
            self.assertTrue(all(
                posted > NOW + 1 for _k, posted in times["c1"]))


class CrashAfterDeliveryStore(ActivityStateStore):
    """配送成立後の活動保存だけ失敗する（落下窓の模擬）。"""

    def complete_delivery_count(self, *args, **kwargs):
        raise sqlite3.OperationalError("simulated crash window")


class TestDeliveryCrashWindowReconcile(unittest.TestCase):
    def test_crash_after_delivery_reconciled_once_on_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            adapter, _guard = make_adapter(
                db, store=CrashAfterDeliveryStore(db))
            result = adapter.process_event(mention("m1", NOW), NOW)
            self.assertEqual(result.status, "delivered")
            # 落下直後のDB状態: outboxはdelivered、活動行はprepareの
            # human保存（連続0）のまま、計上マークはpending。
            states, _ = ActivityStateStore(db).load()
            self.assertEqual(states["c1"].consecutive_posts, 0)
            marks, _ = ActivityStateStore(db).pending_delivery_counts()
            self.assertEqual(len(marks), 1)
            # 投稿時刻も保存前に落ちた形へ寄せる（照合で補う）。
            conn = sqlite3.connect(db)
            conn.execute("DELETE FROM edge_post_times")
            conn.commit()

            # 再起動照合: 連続数・活動時刻・投稿時刻が1回だけ前進。
            logs = []
            adapter2, guard2 = make_adapter(db, logs)
            snapshot = adapter2.activity_snapshot()
            self.assertEqual(snapshot["c1"]["consecutive_posts"], 1)
            self.assertEqual(snapshot["c1"]["last_activity_at"], NOW)
            self.assertEqual(snapshot["c1"]["post_times"], [NOW])
            self.assertEqual(guard2.consecutive_snapshot()["c1"], 1)
            self.assertTrue(any(
                log["event"] == "edge.activity_state.reconciled"
                and log["outcome"] == "applied" for log in logs))

            # もう一度再起動しても二重計上しない。
            adapter3, guard3 = make_adapter(db)
            snapshot3 = adapter3.activity_snapshot()
            self.assertEqual(snapshot3["c1"]["consecutive_posts"], 1)
            self.assertEqual(snapshot3["c1"]["post_times"], [NOW])
            self.assertEqual(guard3.consecutive_snapshot()["c1"], 1)

    def test_pending_mark_without_outbox_record_is_discarded(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            store = ActivityStateStore(db)
            store.save("c1", NOW, 1, NOW, kind="delivery")
            # 配送前に落ちた形: マークだけありoutbox記録が無い。
            store.begin_delivery_count(
                "never-delivered", "c1", "adapter", NOW + 60,
                NOW + 60, NOW + 60)
            logs = []
            adapter, _guard = make_adapter(db, logs)
            snapshot = adapter.activity_snapshot()
            self.assertEqual(snapshot["c1"]["consecutive_posts"], 1)
            self.assertTrue(any(
                log["event"]
                == "edge.activity_state.reconcile_discarded"
                and log["reason"] == "no_outbox_record"
                for log in logs))
            marks, _ = ActivityStateStore(db).pending_delivery_counts()
            self.assertEqual(marks, [])

    def test_superseded_by_human_reset_counts_post_time_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            store = ActivityStateStore(db)
            store.begin_delivery_count(
                "k1", "c1", "adapter", NOW, NOW, NOW)
            # 配送より後に人間の発言でリセット保存済み。
            store.save("c1", NOW + 120, 0, NOW + 120, kind="human")
            result = store.reconcile_delivery_count(
                "k1", NOW, NOW + 180)
            self.assertEqual(result["outcome"], "superseded")
            self.assertEqual(result["consecutive_posts"], 0)
            times, _ = store.load_post_times()
            self.assertEqual(times["c1"], [("k1", NOW)])
            # 二度目は数えない。
            again = store.reconcile_delivery_count(
                "k1", NOW, NOW + 240)
            self.assertEqual(again["outcome"], "already_counted")

    def test_egress_retry_after_human_reset_still_counts(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            store = ActivityStateStore(db)
            store.begin_delivery_count(
                "k1", "c1", "adapter", NOW, NOW, NOW)
            store.save("c1", NOW + 120, 0, NOW + 120, kind="human")
            # 実際の配送成立はリセットより後（egress再送）なら数える。
            result = store.reconcile_delivery_count(
                "k1", NOW + 300, NOW + 300)
            self.assertEqual(result["outcome"], "applied")
            self.assertEqual(result["consecutive_posts"], 1)


class TestPeriodicPostTimePersistence(unittest.TestCase):
    def test_periodic_delivery_post_time_survives_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            memory = MemoryStore(db)
            memory.record("c1", "u1", "今日の話題", NOW - 60)
            guard = Guard({"c1"}, max_posts_per_hour=30,
                          max_consecutive=2)
            store = ActivityStateStore(db)
            guard.set_post_time_sinks(
                store.append_post_time, store.prune_post_times)
            generator = PeriodicGenerator(
                memory=memory, guard=guard,
                egress=Egress(PUBLIC_KEY, db_path=db),
                core=CapturingCore(), verify_public_key=PUBLIC_KEY,
                tenant_id=TENANT, token="t",
                channels={GenerationKind.SUMMARY: "c1"},
                activity_store=store, db_path=db)
            result = generator.generate_once(
                GenerationKind.SUMMARY, "c1", NOW)
            self.assertEqual(result.status, "delivered")
            times, _ = ActivityStateStore(db).load_post_times()
            self.assertEqual(
                [posted for _k, posted in times["c1"]], [NOW])
            marks, _ = ActivityStateStore(db).pending_delivery_counts()
            self.assertEqual(marks, [])


if __name__ == "__main__":
    unittest.main()
