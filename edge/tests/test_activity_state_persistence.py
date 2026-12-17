"""Edge活動時刻・連続数の再起動跨ぎ永続化の回帰テスト。

レーンC第239波: チャンネルごとの最終活動時刻と連続投稿数を
SQLiteへ永続化し、再起動後にadapterの写しとguardの連続制限を
同じ値で復元する。時刻と数値のみで本文字段は無い。破損・欠落は
初期値＋ログ明示。prepare時点で新しい活動時刻を先に保存して
からCoreへ渡すため、Coreの休息補完（保存時刻経過との大きい方を
1回だけ消費）と合わせても同じ空白を二重に数えない。
実Discord・実Core接続は行わない。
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
from edge.contracts import Instruction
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


def mention(event_id, at, channel="c1"):
    return {"event_id": event_id, "channel_id": channel,
            "author_id": "u1", "text": "質問です", "created_at": at,
            "mentions_self": True}


def make_adapter(db_path, core=None, logs=None, store=None):
    guard = Guard({"c1", "c2"}, max_posts_per_hour=30,
                  max_consecutive=2)
    adapter = IntegrationAdapter(
        extractor=CandidateExtractor({"c1", "c2"}, self_author_id="self"),
        memory=MemoryStore(db_path), consent=ConsentStore(db_path),
        guard=guard, egress=Egress(PUBLIC_KEY, db_path=db_path),
        core=core or CapturingCore(), verify_public_key=PUBLIC_KEY,
        tenant_id=TENANT, token="t",
        activity_store=store if store is not None
        else ActivityStateStore(db_path),
        activity_log=(logs.append if logs is not None else None))
    return adapter, guard


class TestActivityStateStore(unittest.TestCase):
    def test_roundtrip_and_schema_has_no_body_columns(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            store = ActivityStateStore(db)
            store.save("c1", NOW, 3, NOW + 1)
            store.save("c1", NOW + 60, 4, NOW + 61)  # 上書き
            states, corrupt = ActivityStateStore(db).load()
            self.assertEqual(corrupt, [])
            self.assertEqual(states["c1"].last_activity_at, NOW + 60)
            self.assertEqual(states["c1"].consecutive_posts, 4)
            conn = sqlite3.connect(db)
            columns = [row[1] for row in conn.execute(
                "PRAGMA table_info(edge_activity_state)")]
            self.assertEqual(columns, ["channel_id", "last_activity_at",
                                       "consecutive_posts",
                                       "updated_at", "updated_kind"])

    def test_corrupt_rows_fall_back_with_reason_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            ActivityStateStore(db).save("c1", NOW, 1, NOW)
            conn = sqlite3.connect(db)
            # 型破損（本文が紛れ込んだ想定）・範囲破損を直接入れる。
            conn.execute(
                "INSERT INTO edge_activity_state"
                " (channel_id, last_activity_at,"
                "  consecutive_posts, updated_at) VALUES"
                " ('c2', '本文らしき文字列', 1, ?)", (NOW,))
            conn.execute(
                "INSERT INTO edge_activity_state"
                " (channel_id, last_activity_at,"
                "  consecutive_posts, updated_at) VALUES"
                " ('c3', ?, 'x', ?)", (NOW, NOW))
            conn.commit()
            states, corrupt = ActivityStateStore(db).load()
            self.assertEqual(sorted(states), ["c1"])
            self.assertEqual(sorted(corrupt),
                             ["consecutive_posts_invalid",
                              "last_activity_at_invalid"])


class TestAdapterRestartRestore(unittest.TestCase):
    def test_burst_restart_restores_gap_and_consecutive(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            core = CapturingCore()
            adapter, _guard = make_adapter(db, core)
            # バースト: 検知を先行させてから配送し連続数を積む。
            prepared = [adapter.prepare(mention(f"m{i}", NOW + i),
                                         NOW + i) for i in range(3)]
            for item in prepared:
                result = adapter.decide_and_deliver(item, NOW + 10)
                self.assertEqual(result.status, "delivered")
            snapshot = adapter.activity_snapshot()
            self.assertEqual(snapshot["c1"]["consecutive_posts"], 3)
            last_activity = snapshot["c1"]["last_activity_at"]

            # 再起動: 新しいadapter/guardが同じDBから復元する。
            logs = []
            core2 = CapturingCore()
            adapter2, guard2 = make_adapter(db, core2, logs)
            self.assertEqual(adapter2.activity_snapshot(), snapshot)
            self.assertEqual(guard2.consecutive_snapshot()["c1"], 3)
            self.assertTrue(any(
                log["event"] == "edge.activity_state.restored"
                for log in logs))
            # 復元した連続数で自走投稿は連続制限に掛かる
            # （再起動で制限が初期化されない）。
            unsigned = Instruction(
                instruction_id="i1", idempotency_key="k1", action="post",
                channel_id="c1", text="自走です", expires_at=NOW + 600)
            instruction = replace(unsigned, signature=sign_payload(
                unsigned.payload(), PRIVATE_KEY))
            verdict = guard2.verify(instruction, NOW + 20)
            self.assertEqual(verdict.reason, "consecutive_limit")

            # 6時間空白後の発言: 復元した最終活動時刻から間隔が
            # そのまま供給される（再起動前と同じ判定材料）。
            at = last_activity + 6 * 3600
            adapter2.process_event(mention("m9", at), at)
            self.assertAlmostEqual(
                core2.signals[-1].hours_since_activity, 6.0, places=3)
            # 直後の発言では同じ空白を再供給しない。
            adapter2.process_event(mention("m10", at + 60), at + 60)
            self.assertLess(core2.signals[-1].hours_since_activity, 0.1)

            # もう一度再起動しても、消費済みの空白は戻らない
            # （prepare時点で保存済みのため二重回復しない）。
            core3 = CapturingCore()
            adapter3, _guard3 = make_adapter(db, core3)
            adapter3.process_event(mention("m11", at + 120), at + 120)
            self.assertLess(core3.signals[-1].hours_since_activity, 0.1)

    def test_missing_state_is_initial_values_with_log(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            logs = []
            core = CapturingCore()
            adapter, guard = make_adapter(db, core, logs)
            self.assertEqual(adapter.activity_snapshot(), {})
            self.assertEqual(guard.consecutive_snapshot(), {})
            self.assertTrue(any(
                log["event"] == "edge.activity_state.missing"
                and log["fallback"] == "initial_values" for log in logs))
            # 初回は間隔を捏造しない。
            adapter.process_event(mention("m1", NOW), NOW)
            self.assertEqual(core.signals[-1].hours_since_activity, 0.0)

    def test_corrupt_and_future_rows_fall_back_with_log(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            ActivityStateStore(db).save(
                "c1", NOW + 10 * 365 * 86400, 5, NOW)  # 未来へ破損
            conn = sqlite3.connect(db)
            conn.execute(
                "INSERT INTO edge_activity_state"
                " (channel_id, last_activity_at,"
                "  consecutive_posts, updated_at) VALUES"
                " ('c2', 'x', 1, ?)", (NOW,))
            conn.commit()
            logs = []
            core = CapturingCore()
            adapter, _guard = make_adapter(db, core, logs)
            self.assertTrue(any(
                log["event"] == "edge.activity_state.corrupt"
                for log in logs))
            # 未来の最終活動時刻は捨てられ、間隔は捏造されない。
            adapter.process_event(mention("m1", NOW), NOW)
            self.assertEqual(core.signals[-1].hours_since_activity, 0.0)
            self.assertEqual(
                adapter.activity_snapshot()["c1"]["last_activity_at"],
                NOW)

    def test_save_failure_closes_before_core_and_rolls_back(self):
        class FailingStore:
            def load(self):
                return {}, []

            def load_post_times(self):
                return {}, []

            def pending_delivery_counts(self):
                return [], []

            def append_post_time(self, *args):
                raise sqlite3.OperationalError("disk full")

            def prune_post_times(self, *args):
                raise sqlite3.OperationalError("disk full")

            def save(self, *args, **kwargs):
                raise sqlite3.OperationalError("disk full")

        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            logs = []
            core = CapturingCore()
            adapter, guard = make_adapter(
                db, core, logs, store=FailingStore())
            result = adapter.process_event(mention("m1", NOW), NOW)
            # 保存できない空白をCoreへ渡さない（消費後の再供給で
            # 二重回復する経路を作らない）。
            self.assertEqual(result.status, "rejected")
            self.assertEqual(result.reason,
                             "activity_state_save_failed")
            self.assertEqual(core.signals, [])
            self.assertEqual(adapter.activity_snapshot(), {})
            self.assertTrue(any(
                log["event"] == "edge.activity_state.save_failed"
                for log in logs))

    def test_channels_are_independent(self):
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "edge.db")
            adapter, _guard = make_adapter(db)
            adapter.process_event(mention("m1", NOW, "c1"), NOW)
            adapter.process_event(
                mention("m2", NOW + 3600, "c2"), NOW + 3600)
            adapter2, _guard2 = make_adapter(db)
            snapshot = adapter2.activity_snapshot()
            self.assertEqual(
                snapshot["c1"]["last_activity_at"], NOW)
            self.assertEqual(
                snapshot["c2"]["last_activity_at"], NOW + 3600)


if __name__ == "__main__":
    unittest.main()
