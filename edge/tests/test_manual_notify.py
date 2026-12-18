"""manual_required通知接続入口の保留記録実測（レーンA第319波）。

最小payload（状態区分・版・時刻・診断参照hashだけ）、同一状態の
再通知間隔抑制、順序flushと冪等、held可視化、回復入口・保持
整理からの記録を確認する。外部送信はしない（合成のみ）。
"""
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from edge import manual_notify
from edge.manual_recovery import (cleanup_expired_snapshots, diagnose,
                                  execute_choice)
from edge.update_journal import begin_update, journal_paths
from edge.update_package import build_package
from shared.signing import derive_public_key

PRIVATE_KEY = hashlib.sha256(
    b"ai-resident-test-only-manual-notify-seed").digest()
PUBLIC_KEY = derive_public_key(PRIVATE_KEY)
NOW = 1_700_000_000.0
REF = "a" * 64


class ManualNotifyTest(unittest.TestCase):
    def test_record_minimal_payload_and_held_visible(self):
        with tempfile.TemporaryDirectory() as tmp:
            result = manual_notify.record_event(
                tmp, "manual_required", from_version="1.6.3",
                to_version="1.6.4", diagnosis_ref=REF, now=NOW,
                environ={})
            self.assertTrue(result["recorded"])
            self.assertEqual(result["held"], 1)
            path = manual_notify.notification_path(tmp, "", {})
            events, malformed = manual_notify.pending_events(path)
            self.assertEqual(malformed, 0)
            self.assertEqual(len(events), 1)
            self.assertEqual(
                set(events[0]),
                {"record_id", "event", "kind", "state", "reason_code",
                 "from_version", "to_version", "diagnosis_hash",
                 "event_at"})
            self.assertEqual(
                (events[0]["kind"], events[0]["state"],
                 events[0]["reason_code"]),
                ("update_manual_required", "active",
                 "manual_required"))
            status = manual_notify.status(path)
            self.assertEqual(
                (status["held"], status["by_event"],
                 status["oldest_at"]),
                (1, {"manual_required": 1}, NOW))

    def test_same_state_suppressed_within_interval(self):
        with tempfile.TemporaryDirectory() as tmp:
            first = manual_notify.record_event(
                tmp, "manual_required", from_version="1.6.3",
                to_version="1.6.4", diagnosis_ref=REF, now=NOW,
                environ={})
            # 診断hashが変わっても同一状態（事象＋版）は抑制する。
            again = manual_notify.record_event(
                tmp, "manual_required", from_version="1.6.3",
                to_version="1.6.4", diagnosis_ref="b" * 64,
                now=NOW + 600, environ={})
            self.assertTrue(first["recorded"])
            self.assertFalse(again["recorded"])
            self.assertTrue(again["suppressed"])
            self.assertEqual(again["held"], 1)
            # 間隔を過ぎれば再通知として残る。
            later = manual_notify.record_event(
                tmp, "manual_required", from_version="1.6.3",
                to_version="1.6.4", diagnosis_ref=REF,
                now=NOW + 3601, environ={})
            self.assertTrue(later["recorded"])
            self.assertEqual(later["held"], 2)
            # 別事象（回復）は抑制されない。
            recovered = manual_notify.record_event(
                tmp, "manual_recovered", from_version="1.6.3",
                to_version="1.6.4", diagnosis_ref=REF,
                now=NOW + 3602, environ={})
            self.assertTrue(recovered["recorded"])

    def test_flush_order_idempotent_and_failure_keeps_pending(self):
        with tempfile.TemporaryDirectory() as tmp:
            for event, at in (("manual_required", NOW),
                              ("snapshot_cleanup", NOW + 10),
                              ("manual_recovered", NOW + 20)):
                manual_notify.record_event(
                    tmp, event, from_version="1.6.3",
                    to_version="1.6.4", diagnosis_ref=REF, now=at,
                    environ={})
            path = manual_notify.notification_path(tmp, "", {})
            sent = []

            def sink(event_id, metadata, now):
                sent.append((event_id, metadata))

            result = manual_notify.flush_pending(path, sink, NOW + 30)
            self.assertEqual(
                (result["flushed"], result["remaining"],
                 result["failed"]), (3, 0, False))
            self.assertEqual(
                [(m["kind"], m["state"]) for _i, m in sent],
                [("update_manual_required", "active"),
                 ("update_snapshot_cleanup", "info"),
                 ("update_manual_required", "resolved")])
            for _event_id, metadata in sent:
                self.assertEqual(
                    set(metadata),
                    {"kind", "state", "reason_code", "event_at",
                     "from_version", "to_version", "diagnosis_hash"})
            self.assertFalse(path.exists())
            # 再flushは空（冪等）。
            self.assertEqual(
                manual_notify.flush_pending(path, sink, NOW + 40)
                ["flushed"], 0)
            # sink失敗時は順序を守って保留に残る。
            manual_notify.record_event(
                tmp, "manual_required", from_version="1.6.4",
                to_version="1.6.5", diagnosis_ref=REF, now=NOW + 50,
                environ={})

            def failing(_event_id, _metadata, _now):
                raise RuntimeError("synthetic")

            result = manual_notify.flush_pending(
                path, failing, NOW + 60)
            self.assertEqual(
                (result["flushed"], result["remaining"],
                 result["failed"]), (0, 1, True))
            self.assertEqual(manual_notify.status(path)["held"], 1)

    def test_invalid_version_and_hash_are_dropped(self):
        with tempfile.TemporaryDirectory() as tmp:
            manual_notify.record_event(
                tmp, "manual_required",
                from_version="free text body", to_version="1.6.4",
                diagnosis_ref="not-a-hash", now=NOW, environ={})
            path = manual_notify.notification_path(tmp, "", {})
            events, _ = manual_notify.pending_events(path)
            self.assertEqual(events[0]["from_version"], "")
            self.assertEqual(len(events[0]["diagnosis_hash"]), 64)
            with self.assertRaises(manual_notify.ManualNotifyError):
                manual_notify.record_event(
                    tmp, "unknown_event", now=NOW, environ={})

    def _manual_install(self, tmp):
        root = Path(tmp)
        (root / "app.py").write_text("# old\n", encoding="utf-8")
        (root / "VERSION").write_text("1.0.0\n", encoding="utf-8")
        manifest, files = build_package(
            "1.1.0", {"app.py": b"# new\n"},
            private_key=PRIVATE_KEY, expires_at=NOW + 86400)
        begin_update(str(root), from_version="1.0.0",
                     to_version="1.1.0", tenant_id="tenant-synth",
                     manifest=manifest, files=files, environ={})
        (root / "app.py").write_text("# neither\n", encoding="utf-8")
        (root / "VERSION").write_text("1.1.0\n", encoding="utf-8")
        return root

    def test_recovery_and_cleanup_record_events(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = self._manual_install(tmp)
            diagnosis = diagnose(str(root), environ={})
            self.assertEqual(diagnosis["state"], "manual_required")
            self.assertEqual(
                diagnosis["notification"]["held"], 0)
            result = execute_choice(
                str(root), choice="restore_old",
                confirm="restore_old", actor="synthetic-op",
                reason="synthetic", health_check=lambda: True,
                now=NOW + 100, environ={})
            self.assertEqual(result["journal_phase"],
                             "manual_recovered_old")
            self.assertTrue(result["notification"]["recorded"])
            # 保持整理: 期間超過archive世代を1つ作って整理する。
            gen = root / ".update-backup.archive" / "expired-gen"
            (gen / "files").mkdir(parents=True)
            stamp = NOW - 40 * 86400
            (gen / "snapshot.json").write_text(json.dumps(
                {"schema": "update-journal/1", "files": {}}))
            (gen / "generation.json").write_text(json.dumps({
                "schema": "update-journal/1",
                "phase": "confirmed_new", "from_version": "0.9.0",
                "to_version": "1.0.0", "settled_at": stamp,
                "archived_at": stamp, "files": {}}))
            cleaned = cleanup_expired_snapshots(
                str(root), confirm="cleanup_expired",
                actor="synthetic-op", reason="synthetic",
                now=NOW + 200, environ={})
            self.assertEqual(len(cleaned["deleted"]), 1)
            self.assertTrue(cleaned["notification"]["recorded"])
            path = manual_notify.notification_path(str(root), "", {})
            events, _ = manual_notify.pending_events(path)
            self.assertEqual(
                [(e["event"], e["state"]) for e in events],
                [("manual_recovered", "resolved"),
                 ("snapshot_cleanup", "info")])
            # 保留ファイルは更新パッケージ予約パスである。
            from edge.update_journal import reserved_package_paths
            self.assertEqual(
                reserved_package_paths(
                    [".update-notification-pending.jsonl"]),
                [".update-notification-pending.jsonl"])


if __name__ == "__main__":
    unittest.main()
